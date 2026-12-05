/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! Streams a command's spooled events to a Build Event Service over
//! `PublishBuildToolEventStream`.
//!
//! The sender reads the spool (`crate::spool`) in order, converts each event it should send, and
//! hands the stream's requests to the transport. Nothing is held for a replay: when a stream
//! fails, the next attempt reads the spool from its start again and sends only what the server
//! has not acknowledged. See [`BesClient::publish`] for why that is correct.

use std::collections::VecDeque;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;

use bes_grpc_proto::google::devtools::build::v1::BuildEvent;
use bes_grpc_proto::google::devtools::build::v1::OrderedBuildEvent;
use bes_grpc_proto::google::devtools::build::v1::PublishBuildToolEventStreamRequest;
use bes_grpc_proto::google::devtools::build::v1::PublishBuildToolEventStreamResponse;
use bes_grpc_proto::google::devtools::build::v1::StreamId;
use bes_grpc_proto::google::devtools::build::v1::build_event;
use bes_grpc_proto::google::devtools::build::v1::publish_build_event_client::PublishBuildEventClient;
use bes_grpc_proto::google::devtools::build::v1::stream_id;
use buck2_cli_proto::command_progress::Progress;
use buck2_credential_helper::CredentialHelper;
use buck2_credential_helper::CredentialHelperSettings;
use buck2_credential_helper::status_rejects_credentials;
use buck2_data::buck_event;
use buck2_data::record_event;
use buck2_data::span_end_event;
use buck2_error::ErrorTag;
use fbinit::FacebookInit;
use prost::Message as _;
use prost_types::Any;
use prost_types::Timestamp;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;
use tonic::metadata::MetadataKey;
use tonic::metadata::MetadataValue;
use tonic::transport::Certificate;
use tonic::transport::Channel;
use tonic::transport::ClientTlsConfig;
use tonic::transport::Endpoint;
use tonic::transport::Identity;

use crate::bazel_converter::BazelEventConverter;
use crate::bazel_converter::BesRemoteServices;
use crate::bazel_converter::encode_bep_event;
use crate::bazel_converter::interrupted_finish_event;
use crate::cas_upload::ArtifactUploadConfig;
use crate::cas_upload::CasUploader;
use crate::cas_upload::MAX_QUEUED_BYTES;
use crate::cas_upload::PendingFile;
use crate::cas_upload::UploadCounts;
use crate::cas_upload::UploadTarget;
use crate::drain::DrainReport;
use crate::filter::redact_sensitive_buckconfig_values;
use crate::filter::should_send_event_data;
use crate::filter::split_target_patterns;
use crate::spool::DEFAULT_SPOOL_MAX_BYTES;
use crate::spool::SpoolGap;
use crate::spool::SpoolItem;
use crate::spool::SpoolSource;

const BUCK2_EVENT_TYPE_URL: &str = "type.googleapis.com/buck.data.BuckEvent";
/// The stream's `project_id`, as the in-daemon sink's Scribe category named it.
pub const PROJECT_ID: &str = "buck2_events";
/// Requests handed to the transport and not yet taken by it. When the connection stops taking
/// them, a send waits here, and `grpc_timeout` later the attempt is given up and resumed on a
/// new connection.
const TRANSPORT_CHANNEL_CAPACITY: usize = 1024;
const CLOSE_POLL_INTERVAL: Duration = Duration::from_millis(100);
/// How often a stream waiting for the spool checks that its connection still carries it.
const IDLE_CHECK_INTERVAL: Duration = Duration::from_millis(250);
// The remote execution client's defaults for the same `[buck2_re_client]` keys
// (remote_execution/oss/re_grpc/src/client.rs:146-150). The BES endpoint is usually the same
// server, so a connection the client gives up on is one the sender gives up on too.
// The 20 s timeout is gRPC's own client default (https://grpc.io/docs/guides/keepalive/, where
// the interval is off by default). An interval under 10 s draws GOAWAY too_many_pings from
// BuildBuddy, whose KeepaliveEnforcementPolicy has MinTime 10 s (v2.310.0
// server/util/grpc_server/grpc_server.go:253-256).
const DEFAULT_GRPC_KEEPALIVE_TIME_SECS: u64 = 60;
const DEFAULT_GRPC_KEEPALIVE_TIMEOUT_SECS: u64 = 20;
const DEFAULT_GRPC_KEEPALIVE_WHILE_IDLE: bool = false;
pub const DEFAULT_RETRY_WINDOW_SECS: u64 = 60;

#[derive(Clone, Debug)]
pub struct BesConfig {
    pub retry_backoff: Duration,
    /// How long a stream may keep failing, without an attempt that caught up with the spool or
    /// was acknowledged further, before the sender gives up on it. `[bes] retry_window_secs`.
    pub retry_window: Duration,
    /// `[bes] spool_max_bytes`: the most a command's spool may hold; see `crate::spool`.
    pub spool_max_bytes: u64,
    pub grpc_timeout: Duration,
    pub bes_backend: Option<String>,
    pub bes_headers: Vec<(String, String)>,
    /// The `[buck2_re_client]` credential helper, when the stream borrows that client's
    /// connection and headers: its headers are added to each attempt's, for the endpoint.
    pub bes_credential_helper: Option<CredentialHelperSettings>,
    pub bes_tls: BesTls,
    pub build_metadata: Vec<(String, String)>,
    pub event_format: BesEventFormat,
    pub upload_successful_action_events: bool,
    /// `[bes] upload_test_outputs`: a test's result lists every file in its outputs directory,
    /// as test.outputs/<path>. Off, only test.lcov is listed.
    pub upload_test_outputs: bool,
    /// Where a Bazel-format stream's files that carry only a CAS digest are named, as
    /// `bytestream://` URIs: the `[buck2_re_client]` CAS and instance name.
    pub cas_uri: Option<CasUri>,
    /// Where a Bazel-format stream writes the files it would carry inline, so that its events
    /// name them by URI; see `crate::cas_upload`.
    pub artifact_upload: Option<ArtifactUploadConfig>,
    pub channel: BesChannelSettings,
    /// The remote services `[buck2_re_client]` names, which a Bazel-format stream reports as the
    /// canonical command line's `remote_cache` and `remote_executor` options.
    pub remote_services: BesRemoteServices,
}

/// The `[buck2_re_client]` keys that bound how long the sender's connection may go unanswered.
/// Unset keys take the remote execution client's defaults. Before these bounds a connection to a
/// server that stopped answering held the stream for as long as TCP took to give up: a quarter of
/// an hour or more.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BesChannelSettings {
    pub grpc_keepalive_time_secs: Option<u64>,
    pub grpc_keepalive_timeout_secs: Option<u64>,
    pub grpc_keepalive_while_idle: Option<bool>,
    pub tcp_keepalive_secs: Option<u64>,
}

impl BesChannelSettings {
    /// HTTP/2 pings find a peer that stopped answering on a connection whose TCP session looks
    /// alive, which only the kernel's retransmission timeout would otherwise end.
    fn apply(&self, endpoint: Endpoint) -> Endpoint {
        endpoint
            .http2_keep_alive_interval(Duration::from_secs(
                self.grpc_keepalive_time_secs
                    .unwrap_or(DEFAULT_GRPC_KEEPALIVE_TIME_SECS),
            ))
            .keep_alive_timeout(Duration::from_secs(
                self.grpc_keepalive_timeout_secs
                    .unwrap_or(DEFAULT_GRPC_KEEPALIVE_TIMEOUT_SECS),
            ))
            .keep_alive_while_idle(
                self.grpc_keepalive_while_idle
                    .unwrap_or(DEFAULT_GRPC_KEEPALIVE_WHILE_IDLE),
            )
            .tcp_keepalive(self.tcp_keepalive_secs.map(Duration::from_secs))
    }
}

/// The CAS a remote test leaves its outputs in, which BuildBuddy reads a file from only through
/// a `bytestream://` URI (app/target/target_test_coverage_card.tsx at v2.310.0).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CasUri {
    pub authority: String,
    pub instance_name: String,
}

impl CasUri {
    /// The CAS `[buck2_re_client]` names: `cas_address`, else `address`, with its instance name.
    pub fn from_re_address(address: &str, instance_name: Option<&str>) -> Option<Self> {
        let address = address.trim();
        let target = address
            .split_once("://")
            .map_or(address, |(_, target)| target)
            .split('/')
            .next()?
            .trim();
        if target.is_empty() {
            return None;
        }
        Some(Self {
            authority: target.to_owned(),
            instance_name: instance_name
                .unwrap_or_default()
                .trim_matches('/')
                .to_owned(),
        })
    }

    pub(crate) fn uri(&self, hash: &str, size: i64) -> String {
        let prefix = if self.instance_name.is_empty() {
            String::new()
        } else {
            format!("{}/", self.instance_name)
        };
        format!(
            "bytestream://{}/{prefix}blobs/{hash}/{size}",
            self.authority
        )
    }

    /// Gives a test output file that carries only a digest the URI that names it in the CAS.
    pub fn name_test_outputs(&self, event: &mut bazel_bep_proto::build_event_stream::BuildEvent) {
        let Some(bazel_bep_proto::build_event_stream::build_event::Payload::TestResult(result)) =
            event.payload.as_mut()
        else {
            return;
        };
        for file in &mut result.test_action_output {
            if file.file.is_some() || file.digest.is_empty() {
                continue;
            }
            let (hash, size) = match file.digest.split_once(':') {
                Some((hash, size)) => match size.parse::<i64>() {
                    Ok(size) if !hash.is_empty() && size >= 0 => (hash.to_owned(), size),
                    _ => continue,
                },
                None if file.length >= 0 => (file.digest.clone(), file.length),
                None => continue,
            };
            file.file = Some(bazel_bep_proto::build_event_stream::file::File::Uri(
                self.uri(&hash, size),
            ));
            file.length = size;
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum BesEventFormat {
    #[default]
    Buck,
    Bazel,
}

impl Default for BesConfig {
    fn default() -> Self {
        Self {
            retry_backoff: Duration::from_millis(500),
            retry_window: Duration::from_secs(DEFAULT_RETRY_WINDOW_SECS),
            spool_max_bytes: DEFAULT_SPOOL_MAX_BYTES,
            grpc_timeout: Duration::from_secs(10),
            bes_backend: None,
            bes_headers: Vec::new(),
            bes_credential_helper: None,
            bes_tls: BesTls::default(),
            build_metadata: Vec::new(),
            event_format: BesEventFormat::Buck,
            upload_successful_action_events: true,
            upload_test_outputs: false,
            cas_uri: None,
            artifact_upload: None,
            channel: BesChannelSettings::default(),
            remote_services: BesRemoteServices::default(),
        }
    }
}

impl BesConfig {
    pub fn bes_enabled(&self) -> bool {
        self.bes_backend
            .as_deref()
            .is_some_and(|backend| !backend.trim().is_empty())
    }
}

impl FromStr for BesEventFormat {
    type Err = buck2_error::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim() {
            "buck" => Ok(Self::Buck),
            "bazel" => Ok(Self::Bazel),
            value => Err(buck2_error::buck2_error!(
                ErrorTag::Input,
                "Invalid `bes.event_format` value `{}` (expected `buck` or `bazel`)",
                value
            )),
        }
    }
}

/// PEM files for the sender's TLS connection. Set by `[bes] connection = re_client`, which hands
/// the remote execution client's identity to the sender. Paths may reference environment
/// variables.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BesTls {
    pub client_cert: Option<String>,
    pub ca_certs: Option<String>,
}

#[derive(Clone, Debug)]
struct ConnectionConfig {
    endpoint: String,
    headers: Vec<(String, String)>,
    credential_helper: Option<Arc<CredentialHelper>>,
    tls: BesTls,
}

#[derive(Clone)]
pub struct BesClient {
    config: BesConfig,
    connection: ConnectionConfig,
    upload: Option<UploadTarget>,
}

/// What a publication has done so far, shared between its task and whoever waits for it, so
/// that a wait that gives up can still say where the stream got to.
#[derive(Default)]
struct PublishProgress {
    /// The highest sequence number the stream has reached on any attempt: its events so far.
    events: AtomicI64,
    /// The highest sequence number the server acknowledged, on any of the stream's attempts.
    acked: Arc<AtomicI64>,
    /// The spool offset just past the last message whose events are all acknowledged.
    acked_spool_offset: AtomicU64,
    attempts: AtomicU64,
    transport_opens: AtomicU64,
    events_offered: AtomicU64,
    other_invocation_events: AtomicU64,
    uploads: Arc<UploadCounts>,
    error: Mutex<Option<String>>,
}

impl PublishProgress {
    fn report(&self, complete: bool) -> DrainReport {
        DrainReport {
            complete,
            events: u64::try_from(self.events.load(Ordering::Relaxed)).unwrap_or(0),
            acked: u64::try_from(self.acked.load(Ordering::Relaxed)).unwrap_or(0),
            acked_spool_offset: self.acked_spool_offset.load(Ordering::Relaxed),
            attempts: self.attempts.load(Ordering::Relaxed),
            transport_opens: self.transport_opens.load(Ordering::Relaxed),
            events_offered: self.events_offered.load(Ordering::Relaxed),
            other_invocation_events: self.other_invocation_events.load(Ordering::Relaxed),
            artifacts_uploaded: self.uploads.uploaded.load(Ordering::Relaxed),
            artifacts_failed: self.uploads.failed.load(Ordering::Relaxed),
            error: self.error.lock().unwrap().clone(),
        }
    }

    fn set_error(&self, error: String) {
        *self.error.lock().unwrap() = Some(error);
    }
}

/// A command's stream being sent by a task of the runtime [`BesClient::publish`] ran on.
pub struct Publication {
    progress: Arc<PublishProgress>,
    task: tokio::task::JoinHandle<DrainReport>,
}

impl Publication {
    /// Waits until the stream ended, acknowledged or given up, or `timeout` passed, when the
    /// stream is abandoned where it got to. The spool must be closed for the stream to end.
    pub async fn finish(mut self, timeout: Duration) -> DrainReport {
        match tokio::time::timeout(timeout, &mut self.task).await {
            Ok(Ok(report)) => report,
            Ok(Err(e)) => {
                self.progress
                    .set_error(format!("the BES sender failed: {e}"));
                self.progress.report(false)
            }
            Err(_) => {
                self.task.abort();
                let report = self.progress.report(false);
                if report.error.is_none() {
                    self.progress.set_error(format!(
                        "{} of {} BES events were not acknowledged within {timeout:?} of the input's end",
                        report.unacked_events(),
                        report.events
                    ));
                }
                self.progress.report(false)
            }
        }
    }

    /// Where the stream is, without waiting.
    pub fn report(&self) -> DrainReport {
        self.progress.report(self.task.is_finished())
    }
}

/// Why an attempt ended short of an acknowledged stream.
struct AttemptFailure {
    status: Status,
    /// The attempt caught up with the spool while the command was still running: the stream is
    /// not failing for good, whatever ended this attempt.
    progressed: bool,
    /// Reading the spool failed. Another pass would read the same file.
    spool: bool,
}

impl BesClient {
    pub fn new(_fb: FacebookInit, config: BesConfig) -> buck2_error::Result<Self> {
        let connection = ConnectionConfig {
            endpoint: bes_backend(config.bes_backend.as_deref())?,
            headers: config.bes_headers.clone(),
            credential_helper: config
                .bes_credential_helper
                .as_ref()
                .map(|settings| settings.build())
                .transpose()
                .map_err(|e| buck2_error::buck2_error!(ErrorTag::Input, "{e:#}"))?
                .map(Arc::new),
            tls: config.bes_tls.clone(),
        };
        // The CAS is dialled with the stream's own headers, credential helper and TLS files, as
        // `[bes] connection = re_client` hands the stream the remote execution client's.
        let upload = match &config.artifact_upload {
            Some(upload) if config.event_format == BesEventFormat::Bazel => Some(UploadTarget {
                endpoint: bes_backend(Some(&upload.backend))?,
                headers: connection.headers.clone(),
                credential_helper: connection.credential_helper.clone(),
                tls: connection.tls.clone(),
                channel: config.channel.clone(),
                connect_timeout: config.grpc_timeout,
                cas: upload.cas.clone(),
                max_bytes: upload.max_bytes,
            }),
            _ => None,
        };
        Ok(Self {
            config,
            connection,
            upload,
        })
    }

    /// Starts streaming `spool`'s events, as the invocation `trace_id` names, on the current
    /// tokio runtime, which must keep running tasks while the caller writes the spool.
    ///
    /// A failed attempt is followed by another, after a backoff, until the stream fails for
    /// `retry_window` without progress or fails in a way no retry can cure. Each attempt reads
    /// the spool from its start into a new converter, assigns sequence numbers from 1, and sends
    /// only the requests past the highest one the server acknowledged. That is the request the
    /// server expects next, because the Bazel converter is deterministic: its output is a
    /// function of the events it was given, in order, the build metadata and remote services it
    /// was configured with, and the helper's environment (`USER`, `HOSTNAME`, `CI`), which do not
    /// change within the helper. It reads no clock (event times come from the events), holds its
    /// state in ordered maps, and collects the hash maps it reads into them, so every pass gives
    /// the same events under the same sequence numbers, and a pass's own state at any message is
    /// the state the previous pass had there. Snapshotting the converter at each acknowledgement
    /// would avoid converting the acknowledged prefix again, but BuildBuddy acknowledges a stream
    /// only once the client half-closes it, so the prefix is almost always empty, and a snapshot
    /// per acknowledgement of a server that acknowledges each event would copy the converter's
    /// state per event. A Buck-format stream sends each event as it is, one request per event.
    pub fn publish(&self, spool: SpoolSource, trace_id: &str) -> Publication {
        let progress = Arc::new(PublishProgress::default());
        let client = self.clone();
        let invocation_id = (!trace_id.is_empty()).then(|| normalize_invocation_id(trace_id));
        let task = tokio::spawn({
            let progress = progress.clone();
            async move { client.run(spool, invocation_id, progress).await }
        });
        Publication { progress, task }
    }

    async fn run(
        self,
        spool: SpoolSource,
        invocation_id: Option<String>,
        progress: Arc<PublishProgress>,
    ) -> DrainReport {
        let mut failing_since: Option<Instant> = None;
        let mut consecutive_failures = 0;
        // Whether the credential helper was asked afresh since the stream last moved on.
        let mut credentials_refreshed = false;
        // One for the publication, so that a blob is written once whatever the attempts.
        let uploader = self
            .upload
            .clone()
            .map(|target| CasUploader::new(target, progress.uploads.clone()));
        loop {
            progress.attempts.fetch_add(1, Ordering::Relaxed);
            let acked_before = progress.acked.load(Ordering::Relaxed);
            let failure = match self
                .attempt(
                    &spool,
                    invocation_id.as_deref(),
                    &progress,
                    uploader.as_ref(),
                )
                .await
            {
                Ok(()) => return progress.report(true),
                Err(failure) => failure,
            };
            let status = failure.status;
            progress.set_error(format!(
                "attempt {}: {} ({:?})",
                progress.attempts.load(Ordering::Relaxed),
                status.message(),
                status.code()
            ));
            if failure.spool {
                tracing::warn!("BES sender: reading the spool failed: {status}; giving up");
                return progress.report(false);
            }
            let progressed =
                failure.progressed || progress.acked.load(Ordering::Relaxed) > acked_before;
            if progressed {
                credentials_refreshed = false;
            }
            // A credential helper's token can expire while the stream runs: the helper is asked
            // afresh, once, before a refusal of its credentials ends the stream, as the RE
            // client refreshes once per call. Without a helper the headers are fixed for the
            // forwarder's life, and redialling with them only repeats the refusal.
            if status_rejects_credentials(&status) && !credentials_refreshed {
                if let Some(helper) = &self.connection.credential_helper {
                    tracing::warn!(
                        "BES sender: the server refused the credential helper's credentials ({:?}); asking it afresh",
                        status.code()
                    );
                    helper.invalidate().await;
                    credentials_refreshed = true;
                    continue;
                }
            }
            // Fresh credentials do not grant a permission the server denied; Bazel retries
            // neither PERMISSION_DENIED nor INVALID_ARGUMENT.
            if status_ends_stream_for_good(&status) {
                tracing::warn!(
                    "BES sender: the server refused the stream ({:?}); it is not sent again",
                    status.code()
                );
                return progress.report(false);
            }
            let now = Instant::now();
            if progressed {
                failing_since = None;
                consecutive_failures = 0;
            }
            let since = *failing_since.get_or_insert(now);
            let window_end = since + self.config.retry_window;
            if now >= window_end {
                tracing::warn!(
                    "BES sender: the stream failed for the whole retry window of {:?}; giving up: {status}",
                    self.config.retry_window
                );
                return progress.report(false);
            }
            // The last attempt falls on the window's edge rather than a whole backoff past it.
            let backoff = backoff_for(&self.config.retry_backoff, consecutive_failures)
                .min(window_end.saturating_duration_since(now));
            consecutive_failures += 1;
            tokio::time::sleep(backoff).await;
        }
    }

    /// One pass over the spool on one connection, through the server's end of the stream.
    async fn attempt(
        &self,
        spool: &SpoolSource,
        invocation_id: Option<&str>,
        progress: &PublishProgress,
        uploader: Option<&CasUploader>,
    ) -> Result<(), AttemptFailure> {
        let spool_failure = |e: std::io::Error| AttemptFailure {
            status: Status::data_loss(format!("reading the spool: {e}")),
            progressed: false,
            spool: true,
        };
        let mut reader = spool.reader().map_err(spool_failure)?;
        let mut pass = Pass::new(self, invocation_id, progress, uploader);
        loop {
            let item = tokio::select! {
                item = reader.next() => item.map_err(spool_failure)?,
                // `next` waits only for the writer's notification, so it is cancelled between
                // frames, never inside one.
                () = tokio::time::sleep(IDLE_CHECK_INTERVAL) => {
                    // Events whose writes ended while the spool was quiet go out now.
                    let checked = match pass.flush_ready(false).await {
                        Ok(()) => pass.check_transport().await,
                        Err(status) => Err(status),
                    };
                    if let Err(status) = checked {
                        return Err(AttemptFailure {
                            status,
                            progressed: pass.caught_up,
                            spool: false,
                        });
                    }
                    continue;
                }
            };
            let sent = match item {
                SpoolItem::Message { bytes, end, gap } => {
                    let sent = match gap {
                        Some(gap) => pass.gap(gap).await,
                        None => Ok(()),
                    };
                    let sent = match sent {
                        Ok(()) => pass.message(&bytes).await,
                        Err(status) => Err(status),
                    };
                    pass.message_ends_at(end);
                    // A live stream that keeps up with its command is not failing for good, however
                    // often its server ends it; once the command has ended, only acknowledgements
                    // say a retry is getting anywhere.
                    if reader.at_published_end() && !spool.is_closed() {
                        pass.caught_up = true;
                    }
                    sent
                }
                SpoolItem::End { gap } => {
                    let sent = match gap {
                        Some(gap) => pass.gap(gap).await,
                        None => Ok(()),
                    };
                    let sent = match sent {
                        Ok(()) => pass.finish().await,
                        Err(status) => Err(status),
                    };
                    match sent {
                        Ok(()) => break,
                        Err(status) => Err(status),
                    }
                }
            };
            if let Err(status) = sent {
                return Err(AttemptFailure {
                    status,
                    progressed: pass.caught_up,
                    spool: false,
                });
            }
        }
        let caught_up = pass.caught_up;
        pass.close().await.map_err(|status| AttemptFailure {
            status,
            progressed: caught_up,
            spool: false,
        })
    }

    async fn open_transport(&self, acked: Arc<AtomicI64>) -> Result<Transport, Status> {
        // The stream's RPC stays open for the build; `grpc_timeout` bounds only connecting.
        let endpoint = endpoint_for(
            &self.connection.endpoint,
            self.config.grpc_timeout,
            &self.connection.tls,
            &self.config.channel,
        )?;
        let channel = connect_within(&endpoint, self.config.grpc_timeout).await?;
        let mut client = PublishBuildEventClient::new(channel);
        let (tx, rx) = mpsc::channel(TRANSPORT_CHANNEL_CAPACITY);
        let taken = Arc::new(TransportProgress {
            opened_at: Instant::now(),
            taken_sequence_number: AtomicI64::new(0),
            taken_at_millis: AtomicU64::new(0),
        });
        let outbound = {
            let taken = taken.clone();
            futures::StreamExt::inspect(ReceiverStream::new(rx), move |request| {
                taken.take(request_sequence_number(request));
            })
        };
        let mut request = tonic::Request::new(outbound);
        attach_headers(
            &mut request,
            &self.connection.headers,
            self.connection.credential_helper.as_deref(),
            &self.connection.endpoint,
        )
        .await?;
        // Events are sent at once; the response and its acknowledgements are read alongside.
        let ack_task = tokio::spawn(async move {
            let response: tonic::Response<
                tonic::codec::Streaming<PublishBuildToolEventStreamResponse>,
            > = client.publish_build_tool_event_stream(request).await?;
            let mut inbound = response.into_inner();
            loop {
                match inbound.message().await {
                    Ok(Some(response)) => {
                        update_max_sequence_number(&acked, response.sequence_number);
                    }
                    Ok(None) => return Ok(()),
                    Err(e) => return Err(e),
                }
            }
        });
        Ok(Transport {
            sender: Some(tx),
            ack_task: AbortOnDrop(ack_task),
            taken,
        })
    }
}

/// A task aborted when its handle goes, so that a stream given up on does not keep its RPC, and
/// the server's view of it, open.
struct AbortOnDrop(tokio::task::JoinHandle<Result<(), Status>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct Transport {
    sender: Option<mpsc::Sender<PublishBuildToolEventStreamRequest>>,
    ack_task: AbortOnDrop,
    taken: Arc<TransportProgress>,
}

impl Transport {
    /// Why the RPC ended, once its sender found the channel closed. The acknowledgement task may
    /// still be finishing.
    async fn ended_status(&mut self) -> Status {
        match tokio::time::timeout(Duration::from_secs(1), &mut self.ack_task.0).await {
            Ok(Ok(Err(status))) => status,
            Ok(Ok(Ok(()))) => Status::unavailable("the BES server ended the stream"),
            Ok(Err(e)) => Status::internal(e.to_string()),
            Err(_) => Status::unavailable("the BES stream was closed"),
        }
    }
}

/// What the HTTP/2 transport has taken from a stream's channel. hyper takes the next event
/// only once the previous one is on the wire, keeping one in hand while it waits for send
/// window (hyper 1.11.1 src/proto/h2/mod.rs:157-186), so an event left untaken means the
/// connection stopped carrying the stream.
struct TransportProgress {
    opened_at: Instant,
    taken_sequence_number: AtomicI64,
    taken_at_millis: AtomicU64,
}

impl TransportProgress {
    fn take(&self, sequence_number: i64) {
        self.taken_sequence_number
            .store(sequence_number, Ordering::Relaxed);
        self.taken_at_millis.store(
            u64::try_from(self.opened_at.elapsed().as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    fn taken_at(&self) -> Instant {
        self.opened_at + Duration::from_millis(self.taken_at_millis.load(Ordering::Relaxed))
    }
}

/// One attempt's pass over the spool.
struct Pass<'a> {
    client: &'a BesClient,
    progress: &'a PublishProgress,
    uploader: Option<&'a CasUploader>,
    /// Events numbered and not yet handed to the transport, oldest first: an event waits for
    /// its files' writes, and every later event waits behind it, since the server takes
    /// events in sequence-number order.
    pending: VecDeque<PendingEvent>,
    /// The inline contents of `pending`'s files.
    pending_bytes: usize,
    invocation_id: Option<String>,
    converter: Option<BazelEventConverter>,
    /// The next request's sequence number. Sequence numbers start at 1.
    next_sequence_number: i64,
    /// The server has the requests through this one, from an earlier attempt.
    resume_after: i64,
    /// Opened for the first request this pass sends, so that a stream whose events the converter
    /// still holds back is not opened without a first event: BuildBuddy cannot end such a stream
    /// at shutdown (v2.310.0 server/build_event_protocol/build_event_server/
    /// build_event_server.go:188-202).
    transport: Option<Transport>,
    /// The highest sequence number handed to the transport.
    last_handed: i64,
    /// When the oldest request the transport has not taken was handed to it.
    untaken_since: Instant,
    /// `(last sequence number, spool offset)` of each message that added requests, oldest first,
    /// until the server acknowledges them.
    unacked_ends: VecDeque<(i64, u64)>,
    saw_command_end: bool,
    last_event_time: Option<Timestamp>,
    events_offered: u64,
    other_invocation_events: u64,
    caught_up: bool,
}

impl<'a> Pass<'a> {
    fn new(
        client: &'a BesClient,
        invocation_id: Option<&str>,
        progress: &'a PublishProgress,
        uploader: Option<&'a CasUploader>,
    ) -> Self {
        let converter = (client.config.event_format == BesEventFormat::Bazel).then(|| {
            let mut converter = BazelEventConverter::new_with_options(
                client.config.build_metadata.iter().cloned(),
                client.config.upload_successful_action_events,
            );
            converter.set_remote_services(client.config.remote_services);
            converter.set_upload_test_outputs(client.config.upload_test_outputs);
            converter
        });
        Self {
            client,
            progress,
            uploader,
            pending: VecDeque::new(),
            pending_bytes: 0,
            invocation_id: invocation_id.map(str::to_owned),
            converter,
            next_sequence_number: 1,
            resume_after: progress.acked.load(Ordering::Relaxed),
            transport: None,
            last_handed: 0,
            untaken_since: Instant::now(),
            unacked_ends: VecDeque::new(),
            saw_command_end: false,
            last_event_time: None,
            events_offered: 0,
            other_invocation_events: 0,
            caught_up: false,
        }
    }

    async fn message(&mut self, bytes: &[u8]) -> Result<(), Status> {
        let Ok(progress) = buck2_cli_proto::CommandProgress::decode(bytes) else {
            return Ok(());
        };
        let Some(Progress::Event(event)) = progress.progress else {
            return Ok(());
        };
        let Some(data) = event.data.as_ref() else {
            return Ok(());
        };
        // A Bazel-format stream keeps the spans its command profile is drawn from, as the lab line's
        // sink did for a Bazel-format sink (`preserve_bazel_logs`).
        if !should_send_event_data(data, true, self.converter.is_some()) {
            return Ok(());
        }
        let mut parsed = ParsedMessage::from_event(*event);
        redact_sensitive_buckconfig_values(&mut parsed.buck_event);
        // The daemon's dispatcher in buck2_server's daemon/state.rs sends events outside any
        // command under the nil trace ID.
        if parsed.is_daemon_scoped {
            return Ok(());
        }
        let trace_id = &parsed.buck_event.trace_id;
        if !trace_id.is_empty() {
            let id = normalize_invocation_id(trace_id);
            match &self.invocation_id {
                None => self.invocation_id = Some(id),
                Some(stream) if *stream != id => {
                    self.other_invocation_events += 1;
                    self.progress
                        .other_invocation_events
                        .fetch_max(self.other_invocation_events, Ordering::Relaxed);
                    return Ok(());
                }
                Some(_) => {}
            }
        }
        self.events_offered += 1;
        self.progress
            .events_offered
            .fetch_max(self.events_offered, Ordering::Relaxed);
        if parsed.event_time.is_some() {
            self.last_event_time = parsed.event_time;
        }
        match self.converter.as_mut() {
            None => {
                let value = parsed.buck_event.encode_to_vec();
                self.send(BuildEvent {
                    event_time: parsed.event_time,
                    event: Some(build_event::Event::ExperimentalBuildToolEvent(Any {
                        type_url: BUCK2_EVENT_TYPE_URL.to_owned(),
                        value,
                    })),
                })
                .await?;
            }
            Some(_) => {
                let split = split_target_patterns(&parsed.buck_event);
                let parts = match &split {
                    Some(parts) => parts.iter().collect(),
                    None => vec![&parsed.buck_event],
                };
                for part in parts {
                    let Some(converter) = self.converter.as_mut() else {
                        break;
                    };
                    let events = converter.convert(self.next_sequence_number, part);
                    for event in events {
                        self.send_bazel(parsed.event_time, event).await?;
                    }
                }
            }
        }
        if parsed.is_command_end || parsed.is_invocation_record {
            self.saw_command_end = true;
        }
        Ok(())
    }

    /// Reports messages the spool left out, where it left them out, so that every pass reports
    /// them at the same point of the stream.
    async fn gap(&mut self, gap: SpoolGap) -> Result<(), Status> {
        let Some(converter) = self.converter.as_mut() else {
            return Ok(());
        };
        for event in converter.note_spool_gap(gap.messages, gap.bytes) {
            self.send(BuildEvent {
                event_time: self.last_event_time,
                event: Some(build_event::Event::BazelEvent(encode_bep_event(&event))),
            })
            .await?;
        }
        Ok(())
    }

    /// The spool ended: sends the final event a server keys on, when the command's end never
    /// came, and the stream's finish.
    async fn finish(&mut self) -> Result<(), Status> {
        // The stream's end waits for its writes, so that the files it names exist when it ends.
        self.flush_ready(true).await?;
        if self.next_sequence_number == 1 {
            // Nothing to stream.
            return Ok(());
        }
        let event_time = self
            .last_event_time
            .or_else(|| Some(SystemTime::now().into()));
        if self.converter.is_some() && !self.saw_command_end {
            // Without it the server has no `BuildFinished` and shows the build running forever.
            self.send(BuildEvent {
                event_time,
                event: Some(build_event::Event::BazelEvent(encode_bep_event(
                    &interrupted_finish_event(event_time),
                ))),
            })
            .await?;
        }
        self.send(BuildEvent {
            event_time,
            event: Some(build_event::Event::ComponentStreamFinished(
                build_event::BuildComponentStreamFinished {
                    r#type: build_event::build_component_stream_finished::FinishType::Finished
                        as i32,
                },
            )),
        })
        .await
    }

    /// Numbers the next event, and says whether the server still needs it.
    fn number_next(&mut self) -> Option<i64> {
        let sequence_number = self.next_sequence_number;
        self.next_sequence_number += 1;
        self.progress
            .events
            .fetch_max(sequence_number, Ordering::Relaxed);
        (sequence_number > self.resume_after).then_some(sequence_number)
    }

    async fn send(&mut self, event: BuildEvent) -> Result<(), Status> {
        let Some(sequence_number) = self.number_next() else {
            return Ok(());
        };
        if self.pending.is_empty() {
            return self.hand(sequence_number, event).await;
        }
        self.pending.push_back(PendingEvent {
            sequence_number,
            bytes: 0,
            body: PendingBody::Ready(event),
        });
        self.flush_ready(false).await
    }

    /// Sends a Bazel event once the inline files it names are written, or failed to be. Waiting
    /// here holds only the events behind it: the spool is read on, until `MAX_QUEUED_BYTES` of
    /// inline contents wait.
    async fn send_bazel(
        &mut self,
        event_time: Option<Timestamp>,
        mut event: bazel_bep_proto::build_event_stream::BuildEvent,
    ) -> Result<(), Status> {
        if let Some(cas_uri) = &self.client.config.cas_uri {
            cas_uri.name_test_outputs(&mut event);
        }
        let Some(sequence_number) = self.number_next() else {
            return Ok(());
        };
        let files = match self.uploader {
            Some(uploader) => uploader.start(&mut event),
            None => Vec::new(),
        };
        if files.is_empty() && self.pending.is_empty() {
            return self
                .hand(sequence_number, bazel_build_event(event_time, &event))
                .await;
        }
        let bytes = files.iter().map(PendingFile::size).sum();
        self.pending_bytes += bytes;
        self.pending.push_back(PendingEvent {
            sequence_number,
            bytes,
            body: PendingBody::Bazel {
                event_time,
                event: Box::new(event),
                files,
            },
        });
        self.flush_ready(false).await
    }

    /// Hands the transport the pending events whose writes are done, in order. With `wait`, or
    /// once too many contents wait, it waits for the oldest event's writes instead of stopping
    /// there.
    async fn flush_ready(&mut self, wait: bool) -> Result<(), Status> {
        while let Some(front) = self.pending.front() {
            if !front.is_ready() {
                if !wait && self.pending_bytes <= MAX_QUEUED_BYTES {
                    return Ok(());
                }
                futures::future::join_all(front.outcomes()).await;
            }
            let front = self.pending.pop_front().expect("checked above");
            self.pending_bytes -= front.bytes;
            let event = match front.body {
                PendingBody::Ready(event) => event,
                PendingBody::Bazel {
                    event_time,
                    mut event,
                    files,
                } => {
                    if let Some(uploader) = self.uploader {
                        uploader.finish(&mut event, &files);
                    }
                    bazel_build_event(event_time, &event)
                }
            };
            self.hand(front.sequence_number, event).await?;
        }
        Ok(())
    }

    async fn hand(&mut self, sequence_number: i64, event: BuildEvent) -> Result<(), Status> {
        let invocation_id = self
            .invocation_id
            .get_or_insert_with(|| uuid::Uuid::new_v4().to_string())
            .clone();
        let mut request = PublishBuildToolEventStreamRequest {
            ordered_build_event: Some(OrderedBuildEvent {
                stream_id: Some(StreamId {
                    build_id: invocation_id.clone(),
                    invocation_id,
                    component: stream_id::BuildComponent::Tool as i32,
                }),
                sequence_number,
                event: Some(event),
            }),
            notification_keywords: Vec::new(),
            project_id: PROJECT_ID.to_owned(),
            check_preceding_lifecycle_events_present: false,
        };
        if sequence_number == 1 {
            request
                .notification_keywords
                .push("source=buck2".to_owned());
        }
        if self.transport.is_none() {
            let transport = self
                .client
                .open_transport(self.progress.acked.clone())
                .await?;
            self.progress
                .transport_opens
                .fetch_add(1, Ordering::Relaxed);
            self.transport = Some(transport);
        }
        let transport = self.transport.as_mut().expect("opened above");
        if transport
            .taken
            .taken_sequence_number
            .load(Ordering::Relaxed)
            >= self.last_handed
        {
            self.untaken_since = Instant::now();
        }
        let sender = transport.sender.as_ref().expect("open until close");
        let timeout = self.client.config.grpc_timeout;
        match tokio::time::timeout(timeout, sender.send(request)).await {
            Ok(Ok(())) => {
                self.last_handed = sequence_number;
                Ok(())
            }
            Ok(Err(_)) => Err(transport.ended_status().await),
            Err(_) => Err(Status::deadline_exceeded(format!(
                "the BES stream accepted no event for {timeout:?}"
            ))),
        }
    }

    /// Whether the connection took no request for `grpc_timeout` while one waited: a server
    /// that stays connected but stops reading, which keepalive does not notice. Waiting longer
    /// would hold the stream open on the server with events it never gets. Also notices a server
    /// that ended the stream while nothing was being sent.
    fn stalled(&self, transport: &Transport) -> bool {
        let taken = &transport.taken;
        taken.taken_sequence_number.load(Ordering::Relaxed) < self.last_handed
            && self.untaken_since.max(taken.taken_at()).elapsed() >= self.client.config.grpc_timeout
    }

    async fn check_transport(&mut self) -> Result<(), Status> {
        let Some(transport) = self.transport.as_ref() else {
            return Ok(());
        };
        let stalled = self.stalled(transport);
        let transport = self.transport.as_mut().expect("checked above");
        if transport.ack_task.0.is_finished() {
            return Err(transport.ended_status().await);
        }
        if stalled {
            let stall = self.client.config.grpc_timeout;
            tracing::warn!("BES sender: the stream took no event for {stall:?}; resetting it");
            return Err(Status::deadline_exceeded(format!(
                "the BES stream's connection took no event for {stall:?}"
            )));
        }
        Ok(())
    }

    fn message_ends_at(&mut self, end: u64) {
        let last = self.next_sequence_number - 1;
        match self.unacked_ends.back_mut() {
            Some(back) if back.0 == last => back.1 = end,
            _ => self.unacked_ends.push_back((last, end)),
        }
        self.prune_acked();
    }

    fn prune_acked(&mut self) {
        let acked = self.progress.acked.load(Ordering::Relaxed);
        while let Some(&(last, end)) = self.unacked_ends.front() {
            if last > acked {
                break;
            }
            self.progress
                .acked_spool_offset
                .fetch_max(end, Ordering::Relaxed);
            self.unacked_ends.pop_front();
        }
    }

    /// Half-closes the stream and waits until the server ends it, with every request
    /// acknowledged.
    async fn close(mut self) -> Result<(), Status> {
        let last = self.next_sequence_number - 1;
        let Some(mut transport) = self.transport.take() else {
            // Nothing was sent: the stream is empty, or the server had all of it already.
            return if last <= self.progress.acked.load(Ordering::Relaxed) || last == 0 {
                Ok(())
            } else {
                Err(Status::internal("the BES stream was not opened"))
            };
        };
        drop(transport.sender.take());
        loop {
            self.prune_acked();
            if transport.ack_task.0.is_finished() {
                let ended = (&mut transport.ack_task.0).await;
                self.prune_acked();
                let acked = self.progress.acked.load(Ordering::Relaxed);
                return match ended {
                    Ok(Ok(())) if acked >= last => Ok(()),
                    Ok(Ok(())) => Err(Status::unavailable(format!(
                        "the BES server ended the stream with {} of its {last} events unacknowledged",
                        last - acked
                    ))),
                    Ok(Err(status)) => Err(status),
                    Err(e) => Err(Status::internal(e.to_string())),
                };
            }
            if self.stalled(&transport) {
                let stall = self.client.config.grpc_timeout;
                return Err(Status::deadline_exceeded(format!(
                    "the BES stream's connection took no event for {stall:?}"
                )));
            }
            tokio::time::sleep(CLOSE_POLL_INTERVAL).await;
        }
    }
}

struct PendingEvent {
    sequence_number: i64,
    bytes: usize,
    body: PendingBody,
}

enum PendingBody {
    Ready(BuildEvent),
    Bazel {
        event_time: Option<Timestamp>,
        event: Box<bazel_bep_proto::build_event_stream::BuildEvent>,
        files: Vec<PendingFile>,
    },
}

impl PendingEvent {
    fn is_ready(&self) -> bool {
        match &self.body {
            PendingBody::Ready(_) => true,
            PendingBody::Bazel { files, .. } => files.iter().all(PendingFile::is_done),
        }
    }

    fn outcomes(&self) -> Vec<impl Future<Output = bool> + use<>> {
        match &self.body {
            PendingBody::Ready(_) => Vec::new(),
            PendingBody::Bazel { files, .. } => files.iter().map(PendingFile::outcome).collect(),
        }
    }
}

fn bazel_build_event(
    event_time: Option<Timestamp>,
    event: &bazel_bep_proto::build_event_stream::BuildEvent,
) -> BuildEvent {
    BuildEvent {
        event_time,
        event: Some(build_event::Event::BazelEvent(encode_bep_event(event))),
    }
}

struct ParsedMessage {
    event_time: Option<Timestamp>,
    buck_event: buck2_data::BuckEvent,
    is_command_end: bool,
    is_invocation_record: bool,
    /// Sent by the daemon's own dispatcher under the nil trace ID, outside any command.
    is_daemon_scoped: bool,
}

impl ParsedMessage {
    fn from_event(event: buck2_data::BuckEvent) -> Self {
        Self {
            event_time: event.timestamp,
            is_command_end: is_command_end(&event),
            is_invocation_record: is_invocation_record(&event),
            is_daemon_scoped: uuid::Uuid::parse_str(&event.trace_id)
                .is_ok_and(|trace_id| trace_id.is_nil()),
            buck_event: event,
        }
    }
}

fn request_sequence_number(request: &PublishBuildToolEventStreamRequest) -> i64 {
    request
        .ordered_build_event
        .as_ref()
        .map_or(0, |ordered| ordered.sequence_number)
}

fn update_max_sequence_number(slot: &AtomicI64, value: i64) {
    slot.fetch_max(value, Ordering::Relaxed);
}

fn backoff_for(initial_backoff: &Duration, attempt: usize) -> Duration {
    let capped = attempt.min(8);
    let multiplier = 1u32 << capped;
    initial_backoff
        .checked_mul(multiplier)
        .unwrap_or(*initial_backoff)
}

// The BES stream ID expects UUID-shaped IDs. We preserve valid UUIDs
// and map malformed IDs deterministically so the same malformed input always
// routes to the same stream.
fn normalize_invocation_id(invocation_id: &str) -> String {
    if let Ok(invocation_id) = uuid::Uuid::parse_str(invocation_id) {
        invocation_id.to_string()
    } else {
        deterministic_uuid_from(invocation_id).to_string()
    }
}

fn deterministic_uuid_from(input: &str) -> uuid::Uuid {
    // FNV-1a 128-bit. Good enough for stable buck2-internal ID normalization
    // without pulling in an additional hash dependency.
    const FNV_OFFSET_BASIS: u128 = 0x6c62272e07bb014262b821756295c58d;
    const FNV_PRIME: u128 = 0x0000000001000000000000000000013B;

    let mut hash = FNV_OFFSET_BASIS;
    for b in input.bytes() {
        hash ^= u128::from(b);
        hash = hash.wrapping_mul(FNV_PRIME);
    }

    let mut bytes = hash.to_be_bytes();
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    uuid::Uuid::from_bytes(bytes)
}

fn is_command_end(event: &buck2_data::BuckEvent) -> bool {
    match &event.data {
        Some(buck_event::Data::SpanEnd(span_end)) => {
            matches!(span_end.data, Some(span_end_event::Data::Command(_)))
        }
        _ => false,
    }
}

fn is_invocation_record(event: &buck2_data::BuckEvent) -> bool {
    match &event.data {
        Some(buck_event::Data::Record(record)) => {
            matches!(record.data, Some(record_event::Data::InvocationRecord(_)))
        }
        _ => false,
    }
}

/// Whether a spooled message is one the spool keeps past its cap: the command's end, its
/// invocation record and its result, which end the stream with the command's outcome.
pub fn ends_the_command(progress: &buck2_cli_proto::CommandProgress) -> bool {
    match &progress.progress {
        Some(Progress::Result(_)) => true,
        Some(Progress::Event(event)) => is_command_end(event) || is_invocation_record(event),
        Some(Progress::PartialResult(_)) | None => false,
    }
}

/// True when no new attempt of a stream can succeed: the server refused this client
/// (UNAUTHENTICATED, a proxy's HTTP 401, or PERMISSION_DENIED), or rejected the stream's own
/// requests (INVALID_ARGUMENT). Bazel retries neither PERMISSION_DENIED nor INVALID_ARGUMENT
/// (NON_RETRYABLE_STATUS_CODES in its BuildEventServiceGrpcClient.java).
fn status_ends_stream_for_good(status: &Status) -> bool {
    status_rejects_credentials(status)
        || matches!(
            status.code(),
            tonic::Code::PermissionDenied | tonic::Code::InvalidArgument
        )
}

fn map_transport_error(err: tonic::transport::Error) -> Status {
    Status::unavailable(err.to_string())
}

/// The configured headers, then the credential helper's for `endpoint`, as metadata on
/// `request`. A helper header replaces a configured header of the same name.
pub(crate) async fn attach_headers<T>(
    request: &mut tonic::Request<T>,
    headers: &[(String, String)],
    credential_helper: Option<&CredentialHelper>,
    endpoint: &str,
) -> Result<(), Status> {
    let metadata = request.metadata_mut();
    for (header_key, header_value) in headers {
        let metadata_key = MetadataKey::from_bytes(header_key.as_bytes())
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let metadata_value = MetadataValue::try_from(header_value.as_str())
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        metadata.insert(metadata_key, metadata_value);
    }
    let Some(helper) = credential_helper else {
        return Ok(());
    };
    // The Bazel credential helper protocol names the endpoint by URI, as the RE client asks
    // for its own endpoints.
    let uri = format!("{}/", endpoint.trim_end_matches('/'));
    let credentials = helper
        .get(&uri)
        .await
        .map_err(|e| Status::unauthenticated(format!("{e:#}")))?;
    for (key, _) in credentials.headers() {
        metadata.remove(key.clone());
    }
    for (key, value) in credentials.headers() {
        metadata.append(key.clone(), value.clone());
    }
    Ok(())
}

pub(crate) fn endpoint_for(
    uri: &str,
    connect_timeout: Duration,
    tls: &BesTls,
    channel: &BesChannelSettings,
) -> Result<Endpoint, Status> {
    let mut endpoint = channel.apply(
        Endpoint::from_shared(uri.to_owned())
            .map_err(|e| Status::internal(e.to_string()))?
            .connect_timeout(connect_timeout),
    );
    if uri
        .split_once("://")
        .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("https"))
    {
        let mut tls_config = match &tls.ca_certs {
            Some(path) => {
                ClientTlsConfig::new().ca_certificate(Certificate::from_pem(read_pem(path)?))
            }
            None => ClientTlsConfig::new().with_enabled_roots(),
        };
        if let Some(path) = &tls.client_cert {
            // One file holds the certificate chain and the key, as for the remote execution
            // client's `tls_client_cert`.
            let pem = read_pem(path)?;
            tls_config = tls_config.identity(Identity::from_pem(&pem, &pem));
        }
        endpoint = endpoint
            .tls_config(tls_config)
            .map_err(|e| Status::internal(e.to_string()))?;
    }
    Ok(endpoint)
}

/// Tonic hands `connect_timeout` to the TCP connector alone (tonic 0.14.6
/// src/transport/channel/endpoint.rs:547), so a peer that accepts the connection and then says
/// nothing holds the TLS handshake for as long as TCP stays up. The whole connection gets the
/// same bound here.
pub(crate) async fn connect_within(
    endpoint: &Endpoint,
    timeout: Duration,
) -> Result<Channel, Status> {
    match tokio::time::timeout(timeout, endpoint.connect()).await {
        Ok(connected) => connected.map_err(map_transport_error),
        Err(_) => {
            tracing::warn!(
                "BES sender: no connection to {} within {:?}",
                endpoint.uri(),
                timeout
            );
            Err(Status::deadline_exceeded(format!(
                "No connection to {} within {:?}",
                endpoint.uri(),
                timeout
            )))
        }
    }
}

fn read_pem(path: &str) -> Result<Vec<u8>, Status> {
    let mut env = |name: &str| std::env::var(name).ok();
    let path = crate::env::expand_bes_config_env_vars_with(path, &mut env);
    std::fs::read(&path).map_err(|e| Status::internal(format!("reading `{path}`: {e}")))
}

fn bes_backend(configured_endpoint: Option<&str>) -> buck2_error::Result<String> {
    let endpoint = configured_endpoint
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            buck2_error::buck2_error!(
                ErrorTag::Input,
                "BES backend is not configured (set `[bes] backend`)"
            )
        })?;

    let (scheme, target) = endpoint.split_once("://").ok_or_else(|| {
        buck2_error::buck2_error!(
            ErrorTag::Input,
            "Invalid BES backend `{}` (expected `grpc://HOST[:PORT]` or `grpcs://HOST[:PORT]`)",
            endpoint
        )
    })?;

    let target = target.trim();
    if target.is_empty() {
        return Err(buck2_error::buck2_error!(
            ErrorTag::Input,
            "Invalid BES backend `{}` (missing target host)",
            endpoint
        ));
    }

    if scheme.eq_ignore_ascii_case("grpc") {
        Ok(format!("http://{target}"))
    } else if scheme.eq_ignore_ascii_case("grpcs") {
        Ok(format!("https://{target}"))
    } else {
        Err(buck2_error::buck2_error!(
            ErrorTag::Input,
            "Invalid BES backend `{}` (expected scheme `grpc://` or `grpcs://`)",
            endpoint
        ))
    }
}

#[cfg(test)]
mod tests;
