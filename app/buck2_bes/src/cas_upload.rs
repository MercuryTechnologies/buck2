/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! Writes the files a Bazel-format stream carries inline to the CAS, so that its events can
//! name them by `bytestream://` URI instead.
//!
//! BuildBuddy shows a file only by URI: the Timing tab reads `command.profile.gz` from the
//! BuildToolLogs event only when its URI starts with `bytestream://`
//! (app/invocation/invocation_timing_card.tsx:121-143 at v2.310.0), and the action and test
//! cards show stdout, stderr and test logs the same way (app/target/action_card.tsx:44-146,
//! app/invocation/invocation_error_card.tsx:59-66). A file carried inline is not shown.
//!
//! Each blob is written once per publication, in a task of its own, at most
//! [`MAX_CONCURRENT_WRITES`] at a time. Its outcome is kept, so that every pass over the spool
//! gives an event the same files: the URI once its Write succeeded, the inline contents if it
//! failed. That keeps the stream a function of the spool, which resuming a stream at the
//! server's acknowledged sequence number relies on (see `BesClient::publish`).

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bazel_bep_proto::build_event_stream as bep;
use buck2_credential_helper::CredentialHelper;
use buck2_hash::BuckMutMap;
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::future::Shared;
use google_grpc_proto::google::bytestream::WriteRequest;
use google_grpc_proto::google::bytestream::byte_stream_client::ByteStreamClient;
use sha2::Digest as _;
use tokio::sync::Semaphore;
use tonic::Status;
use tonic::transport::Channel;

use crate::bes_client::BesChannelSettings;
use crate::bes_client::BesTls;
use crate::bes_client::CasUri;
use crate::bes_client::attach_headers;
use crate::bes_client::connect_within;
use crate::bes_client::endpoint_for;

/// Writes in flight on one publication, as the lab line's sink allowed per stream.
pub(crate) const MAX_CONCURRENT_WRITES: usize = 64;
/// The inline contents a stream may hold in events waiting for their writes before it waits
/// for the oldest of them: about five times a test phase's logs in lab's stress jobs.
pub(crate) const MAX_QUEUED_BYTES: usize = 256 * 1024 * 1024;
/// `[bes] bazel_artifact_upload_max_bytes`: a larger inline file stays inline.
pub const DEFAULT_MAX_BYTES: usize = 10 * 1024 * 1024;
/// The lab line's `bytestream_progress_timeout_secs` default. A Write here is at most
/// `max_bytes` in chunks sent back to back, so one bound on the whole call serves.
const WRITE_TIMEOUT: Duration = Duration::from_secs(60);
/// Under gRPC's default 4 MiB message limit, which a server may keep.
const CHUNK_BYTES: usize = 1024 * 1024;
/// An action's primary output is named by its digest; its contents are never inline.
const PRIMARY_OUTPUT: &str = "primary_output";

/// Where a Bazel-format stream writes its inline files. `[bes] bazel_artifact_upload`, on by
/// default, and the `[buck2_re_client]` CAS.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArtifactUploadConfig {
    /// `grpc://HOST[:PORT]` or `grpcs://HOST[:PORT]`.
    pub backend: String,
    /// The CAS's authority and instance name, which name a blob's URI and resource.
    pub cas: CasUri,
    pub max_bytes: usize,
}

/// Distinct blobs, not files: a blob two events hold is written, and counted, once.
#[derive(Default)]
pub(crate) struct UploadCounts {
    pub(crate) uploaded: AtomicU64,
    pub(crate) failed: AtomicU64,
}

#[derive(Clone, Debug)]
pub(crate) struct UploadTarget {
    /// `http://` or `https://`.
    pub(crate) endpoint: String,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) credential_helper: Option<Arc<CredentialHelper>>,
    pub(crate) tls: BesTls,
    pub(crate) channel: BesChannelSettings,
    pub(crate) connect_timeout: Duration,
    pub(crate) cas: CasUri,
    pub(crate) max_bytes: usize,
}

/// Whether a blob's Write succeeded, shared by every file that holds the blob.
type WriteOutcome = Shared<BoxFuture<'static, bool>>;

pub(crate) struct PendingFile {
    hash: String,
    size: i64,
    outcome: WriteOutcome,
}

impl PendingFile {
    pub(crate) fn size(&self) -> usize {
        usize::try_from(self.size).unwrap_or(usize::MAX)
    }

    pub(crate) fn is_done(&self) -> bool {
        self.outcome.peek().is_some()
    }

    pub(crate) fn outcome(&self) -> WriteOutcome {
        self.outcome.clone()
    }
}

pub(crate) struct CasUploader {
    inner: Arc<Inner>,
}

struct Inner {
    target: UploadTarget,
    client: tokio::sync::Mutex<Option<ByteStreamClient<Channel>>>,
    permits: Semaphore,
    writes: Mutex<BuckMutMap<(String, i64), WriteOutcome>>,
    counts: Arc<UploadCounts>,
    warned: AtomicBool,
}

impl CasUploader {
    pub(crate) fn new(target: UploadTarget, counts: Arc<UploadCounts>) -> Self {
        Self {
            inner: Arc::new(Inner {
                target,
                client: tokio::sync::Mutex::new(None),
                permits: Semaphore::new(MAX_CONCURRENT_WRITES),
                writes: Mutex::new(BuckMutMap::default()),
                counts,
                warned: AtomicBool::new(false),
            }),
        }
    }

    /// Starts writing `event`'s inline files, in the order [`Self::finish`] reads them back,
    /// and names the outputs it lists by digest, which are already in the CAS.
    pub(crate) fn start(&self, event: &mut bep::BuildEvent) -> Vec<PendingFile> {
        self.name_digest_files(event);
        let max_bytes = self.inner.target.max_bytes;
        uploadable_files(event, max_bytes)
            .into_iter()
            .filter_map(|file| match &file.file {
                Some(bep::file::File::Contents(contents)) => Some(self.write(contents)),
                _ => None,
            })
            .collect()
    }

    /// Gives each file `start` wrote whose Write succeeded the blob's URI in place of its
    /// contents. A file whose Write failed stays inline. Every write must be done.
    pub(crate) fn finish(&self, event: &mut bep::BuildEvent, files: &[PendingFile]) {
        let max_bytes = self.inner.target.max_bytes;
        for (file, pending) in uploadable_files(event, max_bytes).into_iter().zip(files) {
            if pending.outcome.peek() == Some(&true) {
                file.file = Some(bep::file::File::Uri(
                    self.inner.target.cas.uri(&pending.hash, pending.size),
                ));
                file.digest = pending.hash.clone();
                file.length = pending.size;
            }
        }
    }

    /// Names an output of NamedSetOfFiles that carries a CAS digest (64 lowercase hex digits
    /// and a size) by its URI, without writing it: a remote action's output is already in the
    /// CAS under the digest buck2 gives it.
    fn name_digest_files(&self, event: &mut bep::BuildEvent) {
        let Some(bep::build_event::Payload::NamedSetOfFiles(set)) = event.payload.as_mut() else {
            return;
        };
        for file in &mut set.files {
            if file.file.is_some() {
                continue;
            }
            let Some((hash, size)) = cas_digest(&file.digest, file.length) else {
                continue;
            };
            file.file = Some(bep::file::File::Uri(self.inner.target.cas.uri(&hash, size)));
            file.length = size;
        }
    }

    fn write(&self, contents: &[u8]) -> PendingFile {
        let hash = hex::encode(sha2::Sha256::digest(contents).as_slice());
        let size = i64::try_from(contents.len()).unwrap_or(i64::MAX);
        let outcome = self
            .inner
            .writes
            .lock()
            .unwrap()
            .entry((hash.clone(), size))
            .or_insert_with(|| {
                let inner = self.inner.clone();
                let hash = hash.clone();
                let data = contents.to_vec();
                let task = tokio::spawn(async move { inner.write(hash, size, data).await });
                async move { task.await.unwrap_or(false) }.boxed().shared()
            })
            .clone();
        PendingFile {
            hash,
            size,
            outcome,
        }
    }
}

impl Inner {
    async fn write(self: Arc<Self>, hash: String, size: i64, data: Vec<u8>) -> bool {
        let Ok(_permit) = self.permits.acquire().await else {
            return false;
        };
        match self.write_blob(&hash, size, data).await {
            Ok(()) => {
                self.counts.uploaded.fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(status) => {
                self.counts.failed.fetch_add(1, Ordering::Relaxed);
                // One warning says why the files stay inline; one per file would bury the log.
                if !self.warned.swap(true, Ordering::Relaxed) {
                    tracing::warn!(
                        "BES sender: writing a file to the CAS at {} failed, and it is sent inline, which BuildBuddy does not show: {status}",
                        self.target.endpoint
                    );
                }
                // The connection may be the one that failed; the next write dials again.
                *self.client.lock().await = None;
                false
            }
        }
    }

    async fn client(&self) -> Result<ByteStreamClient<Channel>, Status> {
        let mut client = self.client.lock().await;
        if let Some(client) = &*client {
            return Ok(client.clone());
        }
        let endpoint = endpoint_for(
            &self.target.endpoint,
            self.target.connect_timeout,
            &self.target.tls,
            &self.target.channel,
        )?;
        let connected =
            ByteStreamClient::new(connect_within(&endpoint, self.target.connect_timeout).await?);
        *client = Some(connected.clone());
        Ok(connected)
    }

    async fn write_blob(&self, hash: &str, size: i64, data: Vec<u8>) -> Result<(), Status> {
        let mut client = self.client().await?;
        let mut request = tonic::Request::new(futures::stream::iter(write_requests(
            upload_resource_name(&self.target.cas.instance_name, hash, size),
            data,
        )));
        attach_headers(
            &mut request,
            &self.target.headers,
            self.target.credential_helper.as_deref(),
            &self.target.endpoint,
        )
        .await?;
        let response = tokio::time::timeout(WRITE_TIMEOUT, client.write(request))
            .await
            .map_err(|_| {
                Status::deadline_exceeded(format!(
                    "the CAS did not answer a Write within {WRITE_TIMEOUT:?}"
                ))
            })??;
        // -1 is BuildBuddy's answer for a blob it already had.
        let committed = response.into_inner().committed_size;
        if committed != size && committed != -1 {
            return Err(Status::data_loss(format!(
                "the CAS committed {committed} of {size} bytes"
            )));
        }
        Ok(())
    }
}

/// The inline files of `event` the uploader writes, in a fixed order: an action's stdout,
/// stderr and metadata logs, a test's outputs, a test summary's logs, and the build tool's
/// logs, which hold `command.profile.gz`. An action's primary output, an empty file and one
/// over `max_bytes` stay as they are.
fn uploadable_files(event: &mut bep::BuildEvent, max_bytes: usize) -> Vec<&mut bep::File> {
    use bep::build_event::Payload;

    let files: Vec<&mut bep::File> = match event.payload.as_mut() {
        Some(Payload::Action(action)) => {
            #[allow(deprecated)]
            let logs = action.action_metadata_logs.iter_mut();
            action
                .stdout
                .iter_mut()
                .chain(action.stderr.iter_mut())
                .chain(logs)
                .collect()
        }
        Some(Payload::TestResult(result)) => result.test_action_output.iter_mut().collect(),
        Some(Payload::TestSummary(summary)) => summary
            .passed
            .iter_mut()
            .chain(summary.failed.iter_mut())
            .collect(),
        Some(Payload::BuildToolLogs(logs)) => logs.log.iter_mut().collect(),
        _ => Vec::new(),
    };
    files
        .into_iter()
        .filter(|file| {
            file.name != PRIMARY_OUTPUT
                && matches!(
                    &file.file,
                    Some(bep::file::File::Contents(contents))
                        if !contents.is_empty() && contents.len() <= max_bytes
                )
        })
        .collect()
}

/// A digest of the CAS's form: 64 lowercase hex digits, and a size after a colon or in
/// `length`.
fn cas_digest(digest: &str, length: i64) -> Option<(String, i64)> {
    let (hash, size) = match digest.split_once(':') {
        Some((hash, size)) => (hash, size.parse::<i64>().ok()?),
        None => (digest, length),
    };
    let is_cas_hash = hash.len() == 64
        && hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    (is_cas_hash && size >= 0).then(|| (hash.to_owned(), size))
}

fn upload_resource_name(instance_name: &str, hash: &str, size: i64) -> String {
    let prefix = if instance_name.is_empty() {
        String::new()
    } else {
        format!("{instance_name}/")
    };
    format!(
        "{prefix}uploads/{}/blobs/{hash}/{size}",
        uuid::Uuid::new_v4()
    )
}

/// The resource is named on the first request only, and the last finishes the write, as the
/// ByteStream API asks (google/bytestream/bytestream.proto, `WriteRequest`).
fn write_requests(resource_name: String, data: Vec<u8>) -> Vec<WriteRequest> {
    let chunks: Vec<&[u8]> = data.chunks(CHUNK_BYTES).collect();
    let last = chunks.len().saturating_sub(1);
    let mut offset = 0i64;
    chunks
        .into_iter()
        .enumerate()
        .map(|(i, chunk)| {
            let request = WriteRequest {
                resource_name: if i == 0 {
                    resource_name.clone()
                } else {
                    String::new()
                },
                write_offset: offset,
                finish_write: i == last,
                data: chunk.to_vec(),
            };
            offset += i64::try_from(chunk.len()).unwrap_or(i64::MAX);
            request
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cas_digest_is_64_lowercase_hex_digits_and_a_size() {
        let hash = "a".repeat(64);
        assert_eq!(
            cas_digest(&format!("{hash}:12"), -1),
            Some((hash.clone(), 12))
        );
        assert_eq!(cas_digest(&hash, 5), Some((hash.clone(), 5)));
        assert_eq!(cas_digest(&"A".repeat(64), 5), None);
        assert_eq!(cas_digest(&"a".repeat(40), 5), None);
        assert_eq!(cas_digest(&hash, -1), None);
    }

    #[test]
    fn a_write_is_chunked_and_finished_on_its_last_request() {
        let requests = write_requests("r".to_owned(), vec![7; CHUNK_BYTES + 3]);
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].resource_name, "r");
        assert!(!requests[0].finish_write);
        assert_eq!(requests[1].resource_name, "");
        assert_eq!(requests[1].write_offset, CHUNK_BYTES as i64);
        assert!(requests[1].finish_write);
        assert_eq!(requests[1].data.len(), 3);
    }
}
