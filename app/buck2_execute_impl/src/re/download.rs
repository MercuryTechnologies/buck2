/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

use std::convert::Infallible;
use std::ops::ControlFlow;
use std::ops::FromResidual;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use buck2_common::file_ops::metadata::FileDigest;
use buck2_common::file_ops::metadata::FileMetadata;
use buck2_common::file_ops::metadata::Symlink;
use buck2_common::file_ops::metadata::TrackedFileDigest;
use buck2_core::execution_types::executor_config::RemoteExecutorUseCase;
use buck2_core::fs::artifact_path_resolver::ArtifactFs;
use buck2_core::fs::buck_out_path::BuildArtifactPath;
use buck2_core::fs::project_rel_path::ProjectRelativePathBuf;
use buck2_data::timing::Micros;
use buck2_directory::directory::directory::Directory;
use buck2_directory::directory::directory_iterator::DirectoryIterator;
use buck2_directory::directory::entry::DirectoryEntry;
use buck2_error::BuckErrorContext;
use buck2_events::dispatch::console_message;
use buck2_events::dispatch::span_async;
use buck2_execute::artifact_value::ArtifactValue;
use buck2_execute::digest::CasDigestFromReExt;
use buck2_execute::digest::CasDigestToReExt;
use buck2_execute::digest_config::DigestConfig;
use buck2_execute::directory::ActionDirectoryEntry;
use buck2_execute::directory::ActionDirectoryMember;
use buck2_execute::directory::ActionSharedDirectory;
use buck2_execute::directory::extract_artifact_value;
use buck2_execute::directory::re_tree_to_directory;
use buck2_execute::execute::executor_stage_async;
use buck2_execute::execute::kind::RemoteCommandExecutionDetails;
use buck2_execute::execute::manager::CommandExecutionManager;
use buck2_execute::execute::manager::CommandExecutionManagerExt;
use buck2_execute::execute::manager::CommandExecutionManagerWithClaim;
use buck2_execute::execute::output::CommandStdStreams;
use buck2_execute::execute::request::CommandExecutionOutput;
use buck2_execute::execute::request::CommandExecutionOutputRef;
use buck2_execute::execute::request::CommandExecutionPaths;
use buck2_execute::execute::request::CommandExecutionRequest;
use buck2_execute::execute::result::CommandExecutionErrorType;
use buck2_execute::execute::result::CommandExecutionMetadata;
use buck2_execute::execute::result::CommandExecutionResult;
use buck2_execute::knobs::CacheHitPresenceCheck;
use buck2_execute::materialize::materializer::CasDownloadInfo;
use buck2_execute::materialize::materializer::DeclareArtifactPayload;
use buck2_execute::materialize::materializer::MaterializationPurpose;
use buck2_execute::materialize::materializer::MaterializeRequest;
use buck2_execute::materialize::materializer::Materializer;
use buck2_execute::re::action_identity::ReActionIdentity;
use buck2_execute::re::error::RemoteExecutionError;
use buck2_execute::re::manager::ManagedRemoteExecutionClient;
use buck2_execute::re::output_trees_download_config::OutputTreesDownloadConfig;
use buck2_execute::re::remote_action_result::RemoteActionResult;
use buck2_execute::re::ttl::re_expiration_from_ttl;
use buck2_fs::paths::RelativePathBuf;
use buck2_fs::paths::forward_rel_path::ForwardRelativePath;
use buck2_hash::BuckMutInsertionMap;
use buck2_hash::BuckMutSet;
use buck2_util::time_span::AnchoredTimeSpanBuilder;
use dice_futures::cancellation::CancellationContext;
use dupe::Dupe;
use futures::FutureExt;
use futures::future;
use jiff::Timestamp;
use remote_execution as RE;
use remote_execution::TCode;
use remote_execution::TDigest;

use crate::executors::local::materialize_inputs;
use crate::re::paranoid_download::ParanoidDownloader;
use crate::storage_resource_exhausted::is_storage_resource_exhausted;

pub async fn download_action_results<'a>(
    request: &CommandExecutionRequest,
    execution_time: AnchoredTimeSpanBuilder,
    materializer: &dyn Materializer,
    re_client: &ManagedRemoteExecutionClient,
    invocation_re_use_case: RemoteExecutorUseCase,
    digest_config: DigestConfig,
    manager: CommandExecutionManager,
    identity: &ReActionIdentity<'_>,
    stage: buck2_data::executor_stage_start::Stage,
    paths: &CommandExecutionPaths,
    requested_outputs: impl IntoIterator<Item = CommandExecutionOutputRef<'a>>,
    details: RemoteCommandExecutionDetails,
    response: &dyn RemoteActionResult,
    paranoid: Option<&ParanoidDownloader>,
    cancellations: &CancellationContext,
    action_exit_code: i32,
    artifact_fs: &ArtifactFs,
    materialize_failed_re_action_inputs: bool,
    materialize_failed_re_action_outputs: bool,
    additional_message: Option<String>,
    output_trees_download_config: &OutputTreesDownloadConfig,
    missing_cas_as_cache_miss: bool,
    presence_check: CacheHitPresenceCheck,
) -> DownloadResult {
    let std_streams = response.std_streams(re_client, digest_config);
    let std_streams = async {
        if request.prefetch_lossy_stderr() {
            std_streams.prefetch_lossy_stderr().await
        } else {
            std_streams
        }
    };

    if action_exit_code != 0 && manager.inner.intend_to_fallback_on_failure {
        // Do not attempt to download outputs in this case so
        // as to avoid cancelling in-flight local execution:
        // either local already finished and the outputs are
        // already there, or local hasn't finished, and then
        // it will produce outputs.

        let std_streams = std_streams.await;
        return DownloadResult::Result(manager.failure(
            response.execution_kind(details),
            BuckMutInsertionMap::default(),
            CommandStdStreams::Remote(std_streams),
            Some(action_exit_code),
            CommandExecutionMetadata::from_re_timing(
                response.timing(),
                Some(execution_time.start_time()),
                execution_time.end_now(),
            ),
            additional_message,
            false,
        ));
    }
    let downloader = CasDownloader {
        materializer,
        re_client,
        digest_config,
        paranoid,
        output_trees_download_config,
        missing_cas_as_cache_miss,
        presence_check,
    };

    let download = downloader.download(
        artifact_fs,
        manager,
        identity,
        stage,
        paths,
        requested_outputs,
        response,
        &details,
        cancellations,
    );

    let (download, std_streams) = future::join(download, std_streams).await;
    let (manager, outputs) = download?;

    let res = match action_exit_code {
        0 => manager.success(
            response.execution_kind(details),
            outputs,
            CommandStdStreams::Remote(std_streams),
            CommandExecutionMetadata::from_re_timing(
                response.timing(),
                Some(execution_time.start_time()),
                execution_time.end_now(),
            ),
        ),
        e => {
            let materialized_inputs = if materialize_failed_re_action_inputs {
                executor_stage_async(
                    buck2_data::ReStage {
                        stage: Some(buck2_data::MaterializeFailedInputs {}.into()),
                    },
                    async move {
                        match materialize_inputs(
                            artifact_fs,
                            materializer,
                            request,
                            digest_config,
                            invocation_re_use_case,
                            Vec::new(),
                        )
                        .await
                        {
                            Ok(materialized_paths) => Some(materialized_paths.paths.clone()),
                            Err(e) => {
                                // TODO(minglunli): Properly handle this and the error below and add a test for it.
                                console_message(format!(
                                    "Failed to materialize inputs for failed action: {e}"
                                ));
                                None
                            }
                        }
                    },
                )
                .await
            } else {
                None
            };

            let materialized_outputs = match materialize_failed_build_outputs(
                artifact_fs,
                materializer,
                request,
                &outputs,
                materialize_failed_re_action_outputs,
                invocation_re_use_case,
            )
            .await
            {
                Ok(materialized_paths) => Some(materialized_paths.clone()),
                Err(e) => {
                    console_message(format!(
                        "Failed to materialize outputs for failed action: {e}"
                    ));
                    None
                }
            };

            manager.failure(
                response.execution_kind_for_failed_actions(
                    details,
                    materialized_inputs,
                    materialized_outputs,
                ),
                outputs,
                CommandStdStreams::Remote(std_streams),
                Some(e),
                CommandExecutionMetadata::from_re_timing(
                    response.timing(),
                    Some(execution_time.start_time()),
                    execution_time.end_now(),
                ),
                additional_message,
                false,
            )
        }
    };

    DownloadResult::Result(res)
}

async fn materialize_failed_build_outputs(
    artifact_fs: &ArtifactFs,
    materializer: &dyn Materializer,
    request: &CommandExecutionRequest,
    available_outputs: &BuckMutInsertionMap<CommandExecutionOutput, ArtifactValue>,
    materialize_failed_re_action_outputs: bool,
    re_use_case: RemoteExecutorUseCase,
) -> buck2_error::Result<Vec<ProjectRelativePathBuf>> {
    let mut paths = vec![];
    if !materialize_failed_re_action_outputs && request.outputs_for_error_handler().is_empty() {
        // Nothing to materialize
        return Ok(paths);
    }

    let materialize_select_outputs: BuckMutSet<&BuildArtifactPath> =
        request.outputs_for_error_handler().iter().collect();

    let mut artifacts = Vec::new();
    for output in request.outputs() {
        if let CommandExecutionOutputRef::BuildArtifact { path, .. } = output {
            // If materialize_failed_re_action_outputs is not set and materialize_select_outputs is not empty,
            // only materialize outputs in the set. Otherwise, materialize all outputs.
            if !materialize_failed_re_action_outputs
                && !materialize_select_outputs.is_empty()
                && !materialize_select_outputs.contains(path)
            {
                continue;
            }

            let value = available_outputs.get(&output.cloned());
            let content_hash = value.and_then(|value| {
                if path.is_content_based_path() {
                    Some(value.content_based_path_hash())
                } else {
                    None
                }
            });

            let resolved = artifact_fs.resolve_build(path, content_hash.as_ref())?;
            // An output the failed run did not produce has nothing to materialize. Its path is
            // still reported, and the error handler decides what its absence means.
            if let Some(value) = value {
                artifacts.push((resolved.clone(), value.dupe()));
            }
            paths.push(resolved);
        }
    }

    if !artifacts.is_empty() {
        let response = materializer
            .materialize(MaterializeRequest {
                artifacts,
                outputs: Vec::new(),
                purpose: MaterializationPurpose::IntermediateOnly,
                re_use_case,
            })
            .await?;
        for result in response.results {
            result?;
        }
        // These are read after the command, by a human or by whatever reads the paths the event
        // names, which no lease can cover; the error handler reads its outputs under one of its
        // own (`materialize_outputs_for_error_handler`).
        drop(response.lease);
    }

    Ok(paths)
}

pub struct CasDownloader<'a> {
    pub materializer: &'a dyn Materializer,
    pub re_client: &'a ManagedRemoteExecutionClient,
    pub digest_config: DigestConfig,
    pub paranoid: Option<&'a ParanoidDownloader>,
    pub output_trees_download_config: &'a OutputTreesDownloadConfig,
    pub missing_cas_as_cache_miss: bool,
    pub presence_check: CacheHitPresenceCheck,
}

/// Where a download's time went. Measured for every download; reported for cache hits. A phase
/// the download did not reach, because it failed earlier, stays `None`.
#[derive(Default)]
struct DownloadPhases {
    tree_admission: Option<Duration>,
    tree_fetch: Option<Duration>,
    local_bookkeeping: Option<Duration>,
    declare: Option<Duration>,
    tree_count: u64,
}

impl DownloadPhases {
    fn to_proto(&self) -> buck2_data::CacheHitTimings {
        let us = |d: Option<Duration>| d.map(|d| Micros::from(d).into());
        buck2_data::CacheHitTimings {
            tree_admission_us: us(self.tree_admission),
            tree_fetch_us: us(self.tree_fetch),
            local_bookkeeping_us: us(self.local_bookkeeping),
            declare_us: us(self.declare),
            tree_count: self.tree_count,
        }
    }
}

impl CasDownloader<'_> {
    async fn download<'a>(
        &self,
        artifact_fs: &ArtifactFs,
        manager: CommandExecutionManager,
        identity: &ReActionIdentity<'_>,
        stage: buck2_data::executor_stage_start::Stage,
        paths: &CommandExecutionPaths,
        requested_outputs: impl IntoIterator<Item = CommandExecutionOutputRef<'a>>,
        output_spec: &dyn RemoteActionResult,
        details: &RemoteCommandExecutionDetails,
        cancellations: &CancellationContext,
    ) -> ControlFlow<
        DownloadResult,
        (
            CommandExecutionManagerWithClaim,
            BuckMutInsertionMap<CommandExecutionOutput, ArtifactValue>,
        ),
    > {
        let manager = manager.with_execution_kind(output_spec.execution_kind(details.clone()));
        let is_cache_hit = matches!(stage, buck2_data::executor_stage_start::Stage::CacheHit(_));
        span_async(
            buck2_data::ExecutorStageStart { stage: Some(stage) },
            async {
                let mut phases = DownloadPhases::default();
                let result = self
                    .download_inner(
                        artifact_fs,
                        manager,
                        identity,
                        paths,
                        requested_outputs,
                        output_spec,
                        details,
                        cancellations,
                        &mut phases,
                    )
                    .await;
                let end = buck2_data::ExecutorStageEnd {
                    cache_hit: is_cache_hit.then(|| phases.to_proto()),
                    ..Default::default()
                };
                (result, end)
            },
        )
        .await
    }

    async fn download_inner<'a>(
        &self,
        artifact_fs: &ArtifactFs,
        manager: CommandExecutionManager,
        identity: &ReActionIdentity<'_>,
        paths: &CommandExecutionPaths,
        requested_outputs: impl IntoIterator<Item = CommandExecutionOutputRef<'a>>,
        output_spec: &dyn RemoteActionResult,
        details: &RemoteCommandExecutionDetails,
        cancellations: &CancellationContext,
        phases: &mut DownloadPhases,
    ) -> ControlFlow<
        DownloadResult,
        (
            CommandExecutionManagerWithClaim,
            BuckMutInsertionMap<CommandExecutionOutput, ArtifactValue>,
        ),
    > {
        let now = Timestamp::now();
        let expires = re_expiration_from_ttl(now, output_spec.ttl(), &identity.action_key);
        // Derived from the clamped expiration rather than the raw TTL so that the two can't
        // disagree, and because the difference of two in-range datetimes can't overflow.
        let ttl = expires.duration_since(now);
        let info = CasDownloadInfo::new_execution(
            details.action_digest.dupe(),
            self.re_client.use_case,
            now,
            ttl,
        );
        let artifacts = self
            .extract_artifacts(
                artifact_fs,
                identity,
                paths,
                requested_outputs,
                output_spec,
                expires,
                &info,
                phases,
            )
            .await;

        let artifacts = match artifacts {
            Ok(artifacts) => artifacts,
            Err(e) => {
                let error: buck2_error::Error =
                    e.context(format!("action_digest={}", details.action_digest));
                if self.missing_cas_as_cache_miss && is_missing_cas_error(&error) {
                    return ControlFlow::Break(DownloadResult::CacheMiss { manager, error });
                }
                let is_storage_resource_exhausted = error
                    .find_typed_context::<RemoteExecutionError>()
                    .is_some_and(|re_client_error| {
                        is_storage_resource_exhausted(re_client_error.as_ref())
                    });
                let error_type = if is_storage_resource_exhausted {
                    CommandExecutionErrorType::StorageResourceExhausted
                } else {
                    CommandExecutionErrorType::Other
                };
                return ControlFlow::Break(DownloadResult::Result(manager.error_classified(
                    "extract_artifacts",
                    error,
                    error_type,
                )));
            }
        };

        if self.missing_cas_as_cache_miss {
            let missing_digest = match self
                .missing_declared_artifact_digest(&artifacts, &info, output_spec)
                .await
            {
                Ok(missing_digest) => missing_digest,
                Err(error) => {
                    return ControlFlow::Break(DownloadResult::Result(manager.error(
                        "verify_artifacts",
                        error.context(format!("action_digest={}", details.action_digest)),
                    )));
                }
            };

            if let Some(missing_digest) = missing_digest {
                if let Err(record_error) = self
                    .re_client
                    .record_missing_remote_cas_digest(missing_digest.clone())
                    .await
                {
                    tracing::warn!(
                        "Failed to remember missing CAS digest `{}` referenced by stale \
                        remote cache entry for action `{}`: {:#}",
                        missing_digest,
                        details.action_digest,
                        record_error
                    );
                }
                let error = buck2_error::buck2_error!(
                    buck2_error::ErrorTag::ReCasArtifactExpired,
                    "Remote cache result for action `{}` references missing CAS digest `{}`",
                    details.action_digest,
                    missing_digest
                );
                return ControlFlow::Break(DownloadResult::CacheMiss { manager, error });
            }
        }

        let (manager, outputs) = match self.paranoid {
            Some(paranoid) => {
                let manager = paranoid
                    .declare_cas_many(
                        self.materializer,
                        manager,
                        info,
                        artifacts.to_declare,
                        cancellations,
                    )
                    .await
                    .map_break(DownloadResult::Result)?;
                (manager, artifacts.mapped_outputs)
            }
            None => {
                // Claim the request before starting the download.
                let start = Instant::now();
                let manager = manager.claim().await;
                *phases.local_bookkeeping.get_or_insert_default() += Instant::now() - start;

                let start = Instant::now();
                let outputs = self.materialize_outputs(artifacts, info).await;
                phases.declare = Some(Instant::now() - start);

                let outputs = match outputs {
                    Ok(outputs) => outputs,
                    Err(e) => {
                        return ControlFlow::Break(DownloadResult::Result(manager.error(
                            "materialize_outputs",
                            e.context(format!("action_digest={}", details.action_digest)),
                        )));
                    }
                };

                (manager, outputs)
            }
        };

        ControlFlow::Continue((manager, outputs))
    }

    async fn extract_artifacts<'a>(
        &self,
        artifact_fs: &ArtifactFs,
        identity: &ReActionIdentity<'_>,
        paths: &CommandExecutionPaths,
        requested_outputs: impl IntoIterator<Item = CommandExecutionOutputRef<'a>>,
        output_spec: &dyn RemoteActionResult,
        expires: Timestamp,
        info: &CasDownloadInfo,
        phases: &mut DownloadPhases,
    ) -> buck2_error::Result<ExtractedArtifacts> {
        // Download process:
        // 1. merges all the outputs (files and trees) into the inputs structure
        // 2. computes the ArtifactValue for all outputs from that merged structure
        // 3. pass those new ArtifactValue to the materializer
        phases.tree_count = output_spec.output_directories().len() as u64;
        let mut start = Instant::now();
        let input_dir = paths.input_directory();
        let output_paths = paths.output_paths();
        let mut input_dir = input_dir.clone().into_builder();

        for x in output_spec.output_files() {
            let digest = FileDigest::from_re(&x.digest.digest, self.digest_config)?;
            let digest = TrackedFileDigest::new_expires(
                digest,
                expires,
                self.digest_config.cas_digest_config(),
            );

            let entry = DirectoryEntry::Leaf(ActionDirectoryMember::File(FileMetadata {
                digest,
                is_executable: x.executable,
            }));

            input_dir.insert(re_forward_path(x.name.as_str())?, entry)?;
        }

        for x in output_spec.output_symlinks() {
            let entry = DirectoryEntry::Leaf(ActionDirectoryMember::Symlink(Arc::new(
                Symlink::new(RelativePathBuf::from_system_path(Path::new(&x.target))?),
            )));
            input_dir.insert(re_forward_path(x.name.as_str())?, entry)?;
        }
        *phases.local_bookkeeping.get_or_insert_default() += Instant::now() - start;

        {
            let _permit = if let Some(semaphore) = self.output_trees_download_config.semaphore() {
                let blob_size = output_spec
                    .output_directories()
                    .iter()
                    .map(|x| x.tree_digest.size_in_bytes)
                    .sum::<i64>();

                let blob_size: u32 = blob_size
                    .try_into()
                    .unwrap_or(semaphore.max_concurrent_bytes);

                start = Instant::now();
                let permit = semaphore
                    .semaphore
                    .acquire_many(blob_size.min(semaphore.max_concurrent_bytes))
                    .await?;
                phases.tree_admission = Some(Instant::now() - start);
                Some(permit)
            } else {
                None
            };

            // Compute the re_outputs from the output_directories
            // This requires traversing the trees to find symlinks that point outside such trees
            start = Instant::now();
            let trees = self
                .re_client
                .download_typed_blobs::<RE::Tree>(
                    Some(identity),
                    output_spec
                        .output_directories()
                        .iter()
                        .map(|x| x.tree_digest.clone())
                        .collect::<Vec<_>>(),
                    info,
                )
                .boxed()
                .await
                .buck_error_context("Failed to download trees")?;
            phases.tree_fetch = Some(Instant::now() - start);

            start = Instant::now();
            for (dir, tree) in output_spec.output_directories().iter().zip(trees) {
                let entry = re_tree_to_directory(&tree, &expires, self.digest_config)?;
                input_dir.insert(
                    re_forward_path(dir.path.as_str())?,
                    DirectoryEntry::Dir(entry),
                )?;
            }
        }

        let mut to_declare = Vec::with_capacity(output_paths.len());
        let mut mapped_outputs = BuckMutInsertionMap::with_capacity(output_paths.len());

        for (requested, (path, _)) in requested_outputs.into_iter().zip(output_paths.iter()) {
            let value = extract_artifact_value(&input_dir, path, self.digest_config)?;
            if let Some(value) = value {
                to_declare.push(DeclareArtifactPayload {
                    path: requested
                        .resolve(
                            artifact_fs,
                            if requested.has_content_based_path() {
                                Some(value.content_based_path_hash())
                            } else {
                                None
                            }
                            .as_ref(),
                        )?
                        .path
                        .to_owned(),
                    artifact: value.dupe(),
                });
                mapped_outputs.insert(requested.cloned(), value);
            }
        }

        *phases.local_bookkeeping.get_or_insert_default() += Instant::now() - start;

        Ok(ExtractedArtifacts {
            to_declare,
            mapped_outputs,
        })
    }

    async fn missing_declared_artifact_digest(
        &self,
        artifacts: &ExtractedArtifacts,
        info: &CasDownloadInfo,
        output_spec: &dyn RemoteActionResult,
    ) -> buck2_error::Result<Option<TDigest>> {
        let digests = cache_hit_cas_digests(
            artifacts.mapped_outputs.values(),
            output_spec,
            self.presence_check,
        );
        if digests.is_empty() {
            return Ok(None);
        }

        let expirations = self.re_client.get_digest_expirations(digests, info).await?;
        Ok(first_expired_digest(expirations, Timestamp::now()))
    }

    async fn materialize_outputs(
        &self,
        artifacts: ExtractedArtifacts,
        info: CasDownloadInfo,
    ) -> buck2_error::Result<BuckMutInsertionMap<CommandExecutionOutput, ArtifactValue>> {
        // Declare the outputs to the materializer
        self.materializer
            .declare_cas_many(Arc::new(info), artifacts.to_declare)
            .boxed()
            .await
            .buck_error_context("Failed to declare in materializer")?;

        Ok(artifacts.mapped_outputs)
    }
}

/// Takes a path that came from RE and tries to convert it to
/// a `ForwardRelativePath`. These paths are supposed to be forward relative,
/// so if the conversion fails, RE is broken.
fn re_forward_path(re_path: &str) -> buck2_error::Result<&ForwardRelativePath> {
    // RE sends us paths with trailing slash.
    ForwardRelativePath::new_trim_trailing_slashes(re_path)
        .buck_error_context("Path received from RE is not normalized.")
}

/// An output the CAS reported missing has a TTL of zero, so it expired when it was asked about.
fn first_expired_digest(expirations: Vec<(TDigest, Timestamp)>, now: Timestamp) -> Option<TDigest> {
    expirations
        .into_iter()
        .find_map(|(digest, expires)| if expires <= now { Some(digest) } else { None })
}

/// The CAS blobs a cache hit is served from: its output files, and the stdout and stderr it
/// stores by digest. A test reads its result from the action's stdout and stderr, so a hit whose
/// streams the CAS has evicted fails the test as surely as a missing output fails a build.
/// BuildBuddy checks a hit's outputs before serving it, but not its streams.
///
/// An output's deps are left out. They are the inputs its symlinks reach into, which the cache
/// entry never promised: an input built locally without an upload is absent from the CAS by
/// design, and counting it rejected every hit on a directory of symlinks into such an input.
fn cache_hit_cas_digests<'a>(
    outputs: impl IntoIterator<Item = &'a ArtifactValue>,
    output_spec: &dyn RemoteActionResult,
    presence_check: CacheHitPresenceCheck,
) -> Vec<TDigest> {
    let mut digests = BuckMutSet::default();
    if presence_check == CacheHitPresenceCheck::Off {
        return Vec::new();
    }
    if presence_check == CacheHitPresenceCheck::All {
        for value in outputs {
            collect_entry_file_digests(value.entry(), &mut digests);
        }
    }
    digests.extend(output_spec.std_stream_digests());
    digests.into_iter().collect()
}

fn collect_entry_file_digests(
    entry: &ActionDirectoryEntry<ActionSharedDirectory>,
    digests: &mut BuckMutSet<TDigest>,
) {
    match entry {
        DirectoryEntry::Dir(directory) => collect_directory_file_digests(directory, digests),
        DirectoryEntry::Leaf(ActionDirectoryMember::File(file)) => {
            digests.insert(file.digest.to_re());
        }
        DirectoryEntry::Leaf(
            ActionDirectoryMember::Symlink(_) | ActionDirectoryMember::ExternalSymlink(_),
        ) => {}
    }
}

fn collect_directory_file_digests(
    directory: &ActionSharedDirectory,
    digests: &mut BuckMutSet<TDigest>,
) {
    for entry in directory.unordered_walk().without_paths() {
        if let DirectoryEntry::Leaf(ActionDirectoryMember::File(file)) = entry {
            digests.insert(file.digest.to_re());
        }
    }
}

struct ExtractedArtifacts {
    to_declare: Vec<DeclareArtifactPayload>,
    mapped_outputs: BuckMutInsertionMap<CommandExecutionOutput, ArtifactValue>,
}

/// Did this download work out?
#[allow(clippy::large_enum_variant)]
pub enum DownloadResult {
    /// Got a result: might be a success, might be a failure. Caller needs to deal with this
    /// result.
    Result(CommandExecutionResult),
    /// The cache entry referenced CAS blobs that were not available anymore.
    /// Optional cache executors can continue to the next executor instead of
    /// turning a stale cache hit into an action error.
    CacheMiss {
        manager: CommandExecutionManager,
        error: buck2_error::Error,
    },
}

impl FromResidual<ControlFlow<Self, Infallible>> for DownloadResult {
    fn from_residual(residual: ControlFlow<Self, Infallible>) -> Self {
        match residual {
            ControlFlow::Break(v) => v,
        }
    }
}

fn is_missing_cas_error(error: &buck2_error::Error) -> bool {
    error
        .find_typed_context::<RemoteExecutionError>()
        .is_some_and(|re_client_error| re_client_error.code == TCode::NOT_FOUND)
}

#[cfg(test)]
mod tests {
    use buck2_execute::re::error::test_re_error;
    use buck2_execute::re::remote_action_result::ActionCacheResult;

    use super::*;

    #[test]
    fn test_download_phases_to_proto() {
        let phases = DownloadPhases {
            tree_admission: None,
            tree_fetch: Some(Duration::from_micros(2)),
            local_bookkeeping: Some(Duration::from_micros(3)),
            declare: Some(Duration::from_micros(4)),
            tree_count: 1,
        };
        assert_eq!(
            phases.to_proto(),
            buck2_data::CacheHitTimings {
                tree_admission_us: None,
                tree_fetch_us: Some(2),
                local_bookkeeping_us: Some(3),
                declare_us: Some(4),
                tree_count: 1,
            },
            "each phase goes to its own field, and an unmeasured one stays unset"
        );
    }

    #[test]
    fn an_output_the_cas_reported_missing_makes_the_hit_a_miss() {
        let present = TDigest {
            hash: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            size_in_bytes: 1,
            ..Default::default()
        };
        let missing = TDigest {
            hash: "89abcdef0123456789abcdef0123456789abcdef".to_owned(),
            size_in_bytes: 2,
            ..Default::default()
        };
        let asked = Timestamp::now();
        let expirations = vec![
            (
                present.clone(),
                buck2_execute::re::ttl::re_expiration_from_ttl(asked, 3 * 60 * 60, &present),
            ),
            (
                missing.clone(),
                buck2_execute::re::ttl::re_expiration_from_ttl(asked, 0, &missing),
            ),
        ];

        assert_eq!(
            first_expired_digest(expirations.clone(), asked),
            Some(missing.clone())
        );
        assert_eq!(first_expired_digest(expirations[..1].to_vec(), asked), None);
    }

    fn digest(hash_byte: char, size_in_bytes: i64) -> TDigest {
        TDigest {
            hash: hash_byte.to_string().repeat(40),
            size_in_bytes,
            ..Default::default()
        }
    }

    /// What `get_digest_expirations` returns from a CAS holding `held`: a held blob lives for
    /// three hours, and one the CAS lacks has a TTL of zero.
    fn expirations_from_cas(
        held: &[TDigest],
        digests: Vec<TDigest>,
        asked: Timestamp,
    ) -> Vec<(TDigest, Timestamp)> {
        digests
            .into_iter()
            .map(|digest| {
                let ttl = if held.contains(&digest) {
                    3 * 60 * 60
                } else {
                    0
                };
                let expires = buck2_execute::re::ttl::re_expiration_from_ttl(asked, ttl, &digest);
                (digest, expires)
            })
            .collect()
    }

    fn cache_hit(action_result: remote_execution::TActionResult2) -> ActionCacheResult {
        ActionCacheResult(
            remote_execution::ActionResultResponse {
                action_result,
                ttl: 3 * 60 * 60,
            },
            buck2_data::CacheType::ActionCache,
        )
    }

    #[test]
    fn a_stderr_the_cas_lost_makes_the_hit_a_miss() {
        let stdout = digest('a', 10);
        let stderr = digest('b', 5112);
        let hit = cache_hit(remote_execution::TActionResult2 {
            stdout_digest: Some(stdout.clone()),
            stderr_digest: Some(stderr.clone()),
            ..Default::default()
        });
        let asked = Timestamp::now();

        let expirations = expirations_from_cas(
            &[stdout],
            cache_hit_cas_digests([], &hit, CacheHitPresenceCheck::All),
            asked,
        );

        assert_eq!(first_expired_digest(expirations, asked), Some(stderr));
    }

    #[test]
    fn a_hit_whose_stdout_and_stderr_the_cas_holds_is_served() {
        let stdout = digest('a', 10);
        let stderr = digest('b', 5112);
        let hit = cache_hit(remote_execution::TActionResult2 {
            stdout_digest: Some(stdout.clone()),
            stderr_digest: Some(stderr.clone()),
            ..Default::default()
        });
        let asked = Timestamp::now();

        let expirations = expirations_from_cas(
            &[stdout, stderr],
            cache_hit_cas_digests([], &hit, CacheHitPresenceCheck::All),
            asked,
        );

        assert_eq!(first_expired_digest(expirations, asked), None);
    }

    #[test]
    fn a_hit_asks_only_about_the_streams_it_would_download() {
        let inline_stdout_digest = digest('a', 13);
        let empty_stderr = digest('e', 0);
        let hit = cache_hit(remote_execution::TActionResult2 {
            stdout_raw: Some(b"inline stdout".to_vec()),
            stdout_digest: Some(inline_stdout_digest),
            stderr_raw: Some(Vec::new()),
            stderr_digest: Some(empty_stderr),
            ..Default::default()
        });

        assert_eq!(
            cache_hit_cas_digests([], &hit, CacheHitPresenceCheck::All),
            Vec::<TDigest>::new()
        );
    }

    #[test]
    fn identifies_missing_cas_errors() {
        let error = test_re_error("missing tree", TCode::NOT_FOUND);

        assert!(is_missing_cas_error(&error));
    }

    #[test]
    fn ignores_non_missing_cas_errors() {
        let error = test_re_error("remote unavailable", TCode::UNAVAILABLE);

        assert!(!is_missing_cas_error(&error));
    }

    #[test]
    fn collects_file_digests_from_artifact_values() -> buck2_error::Result<()> {
        let digest = TDigest {
            hash: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            size_in_bytes: 1,
            ..Default::default()
        };
        let digest_config = DigestConfig::testing_default();
        let file_digest = FileDigest::from_re(&digest, digest_config)?;
        let tracked_digest = TrackedFileDigest::new_expires(
            file_digest,
            Timestamp::now(),
            digest_config.cas_digest_config(),
        );
        let value = ArtifactValue::file(FileMetadata {
            digest: tracked_digest,
            is_executable: false,
        });
        let mut digests = BuckMutSet::default();

        collect_entry_file_digests(value.entry(), &mut digests);

        assert!(digests.contains(&digest));
        Ok(())
    }

    #[test]
    fn the_presence_check_mode_picks_which_digests_a_hit_asks_about() -> buck2_error::Result<()> {
        let digest_config = DigestConfig::testing_default();
        let file = digest('d', 7);
        let value = ArtifactValue::file(FileMetadata {
            digest: TrackedFileDigest::new_expires(
                FileDigest::from_re(&file, digest_config)?,
                Timestamp::now(),
                digest_config.cas_digest_config(),
            ),
            is_executable: false,
        });
        let stdout = digest('e', 10);
        let hit = cache_hit(remote_execution::TActionResult2 {
            stdout_digest: Some(stdout.clone()),
            ..Default::default()
        });
        let mut all = cache_hit_cas_digests([&value], &hit, CacheHitPresenceCheck::All);
        all.sort_by(|a, b| a.hash.cmp(&b.hash));
        assert_eq!(all, vec![file.clone(), stdout.clone()]);
        assert_eq!(
            cache_hit_cas_digests([&value], &hit, CacheHitPresenceCheck::Streams),
            vec![stdout]
        );
        assert_eq!(
            cache_hit_cas_digests([&value], &hit, CacheHitPresenceCheck::Off),
            Vec::<TDigest>::new()
        );
        Ok(())
    }

    #[test]
    fn an_input_reached_through_an_output_symlink_is_not_checked() -> buck2_error::Result<()> {
        let digest_config = DigestConfig::testing_default();
        let pex = digest('c', 11743);
        let mut tree = buck2_execute::directory::ActionDirectoryBuilder::empty_exhaustive();
        tree.insert(
            ForwardRelativePath::new("toolchains/forbid.pex")?,
            DirectoryEntry::Leaf(ActionDirectoryMember::File(FileMetadata {
                digest: TrackedFileDigest::new_expires(
                    FileDigest::from_re(&pex, digest_config)?,
                    Timestamp::now(),
                    digest_config.cas_digest_config(),
                ),
                is_executable: true,
            })),
        )?;
        tree.insert(
            ForwardRelativePath::new("out/zip")?,
            DirectoryEntry::Leaf(ActionDirectoryMember::Symlink(Arc::new(Symlink::new(
                RelativePathBuf::from("../toolchains/forbid.pex"),
            )))),
        )?;
        let value = extract_artifact_value(
            &tree,
            buck2_core::fs::project_rel_path::ProjectRelativePath::unchecked_new("out"),
            digest_config,
        )?
        .expect("out is in the tree");
        assert!(value.deps().is_some());

        let hit = cache_hit(remote_execution::TActionResult2::default());
        assert_eq!(
            cache_hit_cas_digests([&value], &hit, CacheHitPresenceCheck::All),
            Vec::<TDigest>::new()
        );
        Ok(())
    }
}
