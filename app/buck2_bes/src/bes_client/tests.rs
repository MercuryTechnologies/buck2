/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

use std::path::Path;

use bazel_bep_proto::build_event_stream::build_event::Payload;
use bazel_bep_proto::build_event_stream::build_event_id::Id;
use bes_grpc_proto::google::devtools::build::v1::PublishLifecycleEventRequest;
use bes_grpc_proto::google::devtools::build::v1::publish_build_event_server::PublishBuildEvent;
use bes_grpc_proto::google::devtools::build::v1::publish_build_event_server::PublishBuildEventServer;
use buck2_wrapper_common::invocation_id::TraceId;
use google_grpc_proto::google::bytestream::QueryWriteStatusRequest;
use google_grpc_proto::google::bytestream::QueryWriteStatusResponse;
use google_grpc_proto::google::bytestream::ReadRequest;
use google_grpc_proto::google::bytestream::ReadResponse;
use google_grpc_proto::google::bytestream::WriteRequest;
use google_grpc_proto::google::bytestream::WriteResponse;
use google_grpc_proto::google::bytestream::byte_stream_server::ByteStream;
use google_grpc_proto::google::bytestream::byte_stream_server::ByteStreamServer;
use sha2::Digest as _;

use super::*;
use crate::spool::SpoolWriter;

type BazelEvent = bazel_bep_proto::build_event_stream::BuildEvent;

fn command_start_data() -> buck2_data::buck_event::Data {
    buck2_data::buck_event::Data::SpanStart(buck2_data::SpanStartEvent {
        data: Some(buck2_data::CommandStart::default().into()),
    })
}

fn command_end_data() -> buck2_data::buck_event::Data {
    buck2_data::buck_event::Data::SpanEnd(buck2_data::SpanEndEvent {
        data: Some(buck2_data::CommandEnd::default().into()),
        ..Default::default()
    })
}

fn invocation_record_data() -> buck2_data::buck_event::Data {
    buck2_data::buck_event::Data::Record(buck2_data::RecordEvent {
        data: Some(record_event::Data::InvocationRecord(Box::default())),
    })
}

/// An event every stream carries: one request in a Buck-format stream, one progress event in
/// a Bazel-format one.
fn console_data(i: usize) -> buck2_data::buck_event::Data {
    buck2_data::buck_event::Data::Instant(buck2_data::InstantEvent {
        data: Some(buck2_data::instant_event::Data::ConsoleMessage(
            buck2_data::ConsoleMessage {
                message: format!("line {i}"),
            },
        )),
    })
}

/// A spooled message: the event as the daemon forwards it, at a time fixed by `span_id`.
fn message(trace_id: &str, span_id: u64, data: buck2_data::buck_event::Data) -> Vec<u8> {
    buck2_cli_proto::CommandProgress {
        progress: Some(Progress::Event(Box::new(buck2_data::BuckEvent {
            timestamp: Some(Timestamp {
                seconds: 1_000_000 + span_id as i64,
                nanos: 0,
            }),
            trace_id: trace_id.to_owned(),
            span_id,
            parent_id: 0,
            data: Some(data),
        }))),
    }
    .encode_to_vec()
}

/// A command's messages: its start, `n` console messages and its end and record.
fn command(trace_id: &str, n: usize) -> Vec<Vec<u8>> {
    let mut messages = vec![message(trace_id, 1, command_start_data())];
    for i in 0..n {
        messages.push(message(trace_id, 2 + i as u64, console_data(i)));
    }
    messages.push(message(trace_id, 2 + n as u64, command_end_data()));
    messages.push(message(trace_id, 3 + n as u64, invocation_record_data()));
    messages
}

fn spool_in(dir: &Path, max_bytes: u64) -> (SpoolWriter, SpoolSource) {
    SpoolWriter::create(&dir.join("spool.pb"), b"header", max_bytes).expect("spool")
}

fn closed_spool(dir: &Path, messages: &[Vec<u8>]) -> SpoolSource {
    let (mut writer, source) = spool_in(dir, u64::MAX);
    for m in messages {
        assert!(writer.append(m, false));
    }
    writer.close();
    source
}

fn client_for(endpoint: &str, event_format: BesEventFormat) -> BesClient {
    let config = BesConfig {
        bes_backend: Some(endpoint.replacen("http://", "grpc://", 1)),
        retry_backoff: Duration::from_millis(20),
        retry_window: Duration::from_secs(5),
        grpc_timeout: Duration::from_secs(2),
        event_format,
        ..BesConfig::default()
    };
    // SAFETY: `BesClient::new` ignores the token, which outside fbcode stands for nothing.
    BesClient::new(unsafe { fbinit::assume_init() }, config).expect("client")
}

async fn listen() -> (tokio::net::TcpListener, String) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let endpoint = format!("http://{}", listener.local_addr().expect("local addr"));
    (listener, endpoint)
}

fn serve<S: PublishBuildEvent>(listener: tokio::net::TcpListener, service: S) {
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(PublishBuildEventServer::new(service))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
}

/// What one stream carried: each request's sequence number and its event, encoded.
type Received = Arc<Mutex<Vec<Vec<(i64, Vec<u8>)>>>>;

/// Records each stream's requests. With `ack_each`, acknowledges each request as it arrives;
/// otherwise acknowledges nothing until the client half-closes the stream, then every sequence
/// number it carried, provided they follow on from the first without a gap, as BuildBuddy's
/// `postProcessStream` does. The first stream fails, unacknowledged, when it carries
/// `fail_first_stream_at`.
struct RecordingBes {
    ack_each: bool,
    fail_first_stream_at: Option<i64>,
    streams: Received,
}

#[tonic::async_trait]
impl PublishBuildEvent for RecordingBes {
    async fn publish_lifecycle_event(
        &self,
        _request: tonic::Request<PublishLifecycleEventRequest>,
    ) -> Result<tonic::Response<()>, Status> {
        Ok(tonic::Response::new(()))
    }

    type PublishBuildToolEventStreamStream =
        ReceiverStream<Result<PublishBuildToolEventStreamResponse, Status>>;

    async fn publish_build_tool_event_stream(
        &self,
        request: tonic::Request<tonic::Streaming<PublishBuildToolEventStreamRequest>>,
    ) -> Result<tonic::Response<Self::PublishBuildToolEventStreamStream>, Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(1024);
        let index = {
            let mut streams = self.streams.lock().unwrap();
            streams.push(Vec::new());
            streams.len() - 1
        };
        let fail_at = self.fail_first_stream_at.filter(|_| index == 0);
        let ack_each = self.ack_each;
        let streams = self.streams.clone();
        tokio::spawn(async move {
            let mut stream_id = None;
            let ack = |stream_id: Option<StreamId>, sequence_number| {
                Ok(PublishBuildToolEventStreamResponse {
                    stream_id,
                    sequence_number,
                })
            };
            loop {
                match inbound.message().await {
                    Ok(Some(request)) => {
                        let sequence_number = request_sequence_number(&request);
                        let ordered = request.ordered_build_event.unwrap_or_default();
                        stream_id = ordered.stream_id;
                        let event = ordered.event.unwrap_or_default().encode_to_vec();
                        streams.lock().unwrap()[index].push((sequence_number, event));
                        if fail_at == Some(sequence_number) {
                            drop(tx.send(Err(Status::unavailable("injected failure"))).await);
                            return;
                        }
                        if ack_each
                            && tx
                                .send(ack(stream_id.clone(), sequence_number))
                                .await
                                .is_err()
                        {
                            return;
                        }
                    }
                    Ok(None) => break,
                    Err(_) => return,
                }
            }
            if ack_each {
                return;
            }
            let received: Vec<i64> = streams.lock().unwrap()[index]
                .iter()
                .map(|(sequence_number, _)| *sequence_number)
                .collect();
            let first = received.first().copied().unwrap_or(1);
            if received
                .iter()
                .copied()
                .ne(first..first + received.len() as i64)
            {
                drop(
                    tx.send(Err(Status::unknown("event sequence number mismatch")))
                        .await,
                );
                return;
            }
            for sequence_number in received {
                if tx
                    .send(ack(stream_id.clone(), sequence_number))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        });
        Ok(tonic::Response::new(ReceiverStream::new(rx)))
    }
}

async fn serve_recording(ack_each: bool, fail_first_stream_at: Option<i64>) -> (String, Received) {
    let (listener, endpoint) = listen().await;
    let streams = Received::default();
    serve(
        listener,
        RecordingBes {
            ack_each,
            fail_first_stream_at,
            streams: streams.clone(),
        },
    );
    (endpoint, streams)
}

fn sequence_numbers(stream: &[(i64, Vec<u8>)]) -> Vec<i64> {
    stream
        .iter()
        .map(|(sequence_number, _)| *sequence_number)
        .collect()
}

fn bazel_events(stream: &[(i64, Vec<u8>)]) -> Vec<BazelEvent> {
    stream
        .iter()
        .filter_map(
            |(_, event)| match BuildEvent::decode(event.as_slice()).ok()?.event? {
                build_event::Event::BazelEvent(any) => {
                    BazelEvent::decode(any.value.as_slice()).ok()
                }
                _ => None,
            },
        )
        .collect()
}

#[test]
fn normalize_invocation_id_is_deterministic_for_invalid_input() {
    let normalized_1 = normalize_invocation_id("not-a-uuid");
    let normalized_2 = normalize_invocation_id("not-a-uuid");
    assert_eq!(normalized_1, normalized_2);
    assert!(uuid::Uuid::parse_str(&normalized_1).is_ok());
}

#[test]
fn parsed_message_marks_nil_trace_as_daemon_scoped() {
    let event = |trace_id: String| buck2_data::BuckEvent {
        trace_id,
        data: Some(command_start_data()),
        ..Default::default()
    };
    assert!(ParsedMessage::from_event(event(TraceId::null().to_string())).is_daemon_scoped);
    assert!(!ParsedMessage::from_event(event(TraceId::new().to_string())).is_daemon_scoped);
}

#[test]
fn bes_backend_accepts_grpc_and_grpcs_endpoints() {
    assert_eq!(
        bes_backend(Some("grpc://localhost:8980")).unwrap(),
        "http://localhost:8980"
    );
    assert_eq!(
        bes_backend(Some("grpcs://example.com:443")).unwrap(),
        "https://example.com:443"
    );
}

#[test]
fn bes_backend_rejects_non_grpc_endpoints() {
    for endpoint in [
        "http://localhost:8980",
        "https://localhost:8980",
        "localhost:8980",
    ] {
        assert!(
            bes_backend(Some(endpoint)).is_err(),
            "expected `{}` to be rejected",
            endpoint
        );
    }
}

#[test]
fn event_format_defaults_to_buck() {
    assert_eq!(BesConfig::default().event_format, BesEventFormat::Buck);
}

#[test]
fn event_format_parses_supported_values() {
    assert_eq!(
        "buck".parse::<BesEventFormat>().unwrap(),
        BesEventFormat::Buck
    );
    assert_eq!(
        "bazel".parse::<BesEventFormat>().unwrap(),
        BesEventFormat::Bazel
    );
    assert_eq!(
        " bazel ".parse::<BesEventFormat>().unwrap(),
        BesEventFormat::Bazel
    );
}

#[test]
fn event_format_rejects_unknown_values() {
    let err = "Bazel".parse::<BesEventFormat>().unwrap_err();
    assert!(err.to_string().contains("expected `buck` or `bazel`"));
}

#[test]
fn only_the_commands_end_is_kept_past_the_spools_cap() {
    let trace_id = TraceId::new().to_string();
    let decoded = |m: Vec<u8>| buck2_cli_proto::CommandProgress::decode(m.as_slice()).unwrap();
    assert!(!ends_the_command(&decoded(message(
        &trace_id,
        1,
        command_start_data()
    ))));
    assert!(!ends_the_command(&decoded(message(
        &trace_id,
        2,
        console_data(0)
    ))));
    assert!(ends_the_command(&decoded(message(
        &trace_id,
        3,
        command_end_data()
    ))));
    assert!(ends_the_command(&decoded(message(
        &trace_id,
        4,
        invocation_record_data()
    ))));
    assert!(ends_the_command(&buck2_cli_proto::CommandProgress {
        progress: Some(Progress::Result(Default::default())),
    }));
}

/// The bounded queue this replaced held 10,000 events and dropped the rest: on a warm
/// 80,699-target build, 351,246 of them. A command's events are spooled as they come, far
/// faster than the stream sends them, and every one reaches the server, in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn far_more_events_than_the_old_queue_held_reach_the_server_in_order() {
    let (endpoint, streams) = serve_recording(false, None).await;
    let client = client_for(&endpoint, BesEventFormat::Buck);
    let dir = tempfile::tempdir().unwrap();
    let (mut writer, source) = spool_in(dir.path(), u64::MAX);
    let trace_id = TraceId::new().to_string();
    let messages = command(&trace_id, 50_000);
    let count = messages.len();

    let publication = client.publish(source, &trace_id);
    // The daemon's pipe, written while the stream sends.
    let written = std::thread::spawn(move || {
        for m in &messages {
            assert!(writer.append(m, false), "the spool never refuses a message");
        }
        writer.close();
    });
    let report = publication.finish(Duration::from_secs(60)).await;
    written.join().unwrap();

    assert!(report.is_complete(), "{report:?}");
    let streams = streams.lock().unwrap();
    assert_eq!(streams.len(), 1);
    // Each event, then the stream's finish.
    assert_eq!(
        sequence_numbers(&streams[0]),
        (1..=count as i64 + 1).collect::<Vec<_>>()
    );
    let span_ids: Vec<u64> = streams[0][..count]
        .iter()
        .map(
            |(_, event)| match BuildEvent::decode(event.as_slice()).unwrap().event {
                Some(build_event::Event::ExperimentalBuildToolEvent(any)) => {
                    buck2_data::BuckEvent::decode(any.value.as_slice())
                        .unwrap()
                        .span_id
                }
                other => panic!("expected a Buck event, got {other:?}"),
            },
        )
        .collect();
    assert_eq!(span_ids, (1..=count as u64).collect::<Vec<_>>());
    assert_eq!(report.events, count as u64 + 1);
    assert_eq!(report.acked, count as u64 + 1);
    assert_eq!(report.unacked_events(), 0);
}

/// The stream every pass of `messages` gives, sent to a server that fails nothing.
async fn reference_stream(messages: &[Vec<u8>], trace_id: &str) -> Vec<(i64, Vec<u8>)> {
    let (endpoint, streams) = serve_recording(false, None).await;
    let client = client_for(&endpoint, BesEventFormat::Bazel);
    let dir = tempfile::tempdir().unwrap();
    let report = client
        .publish(closed_spool(dir.path(), messages), trace_id)
        .finish(Duration::from_secs(30))
        .await;
    assert!(report.is_complete(), "{report:?}");
    let streams = streams.lock().unwrap();
    assert_eq!(streams.len(), 1);
    streams[0].clone()
}

/// A server that acknowledges each event fails the first stream part way. The next attempt
/// reads the spool again, converts it again, and resumes after the last event acknowledged, so
/// the server takes every event once, in sequence, and the resumed events are those a stream
/// that never failed would have carried.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_killed_part_way_resumes_after_its_last_acknowledged_event() {
    let trace_id = TraceId::new().to_string();
    let messages = command(&trace_id, 2_000);
    let reference = reference_stream(&messages, &trace_id).await;
    let fail_at = 777;
    assert!(reference.len() as i64 > fail_at);

    let (endpoint, streams) = serve_recording(true, Some(fail_at)).await;
    let client = client_for(&endpoint, BesEventFormat::Bazel);
    let dir = tempfile::tempdir().unwrap();
    let report = client
        .publish(closed_spool(dir.path(), &messages), &trace_id)
        .finish(Duration::from_secs(30))
        .await;
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.attempts, 2);

    let streams = streams.lock().unwrap();
    assert_eq!(streams.len(), 2);
    // The failed stream carried `fail_at` without acknowledging it; the second starts there.
    assert_eq!(
        sequence_numbers(&streams[0]),
        (1..=fail_at).collect::<Vec<_>>()
    );
    let accepted: Vec<(i64, Vec<u8>)> = streams[0][..fail_at as usize - 1]
        .iter()
        .chain(streams[1].iter())
        .cloned()
        .collect();
    assert_eq!(
        sequence_numbers(&accepted),
        (1..=reference.len() as i64).collect::<Vec<_>>(),
        "every event once, in sequence"
    );
    // The stream's finish carries the time of the command's last event, so even it is the same.
    assert_eq!(
        accepted, reference,
        "a resumed pass converts as the first did"
    );
    assert_eq!(report.acked, reference.len() as u64);
    assert!(report.acked_spool_offset > 0);
}

/// BuildBuddy acknowledges nothing until a stream is half-closed, so a stream it ends part way
/// is resumed from the first event, and the second stream alone carries all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_killed_by_a_server_that_acks_at_eof_is_sent_again_whole() {
    let trace_id = TraceId::new().to_string();
    let messages = command(&trace_id, 500);
    let reference = reference_stream(&messages, &trace_id).await;

    let (endpoint, streams) = serve_recording(false, Some(100)).await;
    let client = client_for(&endpoint, BesEventFormat::Bazel);
    let dir = tempfile::tempdir().unwrap();
    let report = client
        .publish(closed_spool(dir.path(), &messages), &trace_id)
        .finish(Duration::from_secs(30))
        .await;
    assert!(report.is_complete(), "{report:?}");
    let streams = streams.lock().unwrap();
    assert_eq!(streams.len(), 2);
    assert_eq!(streams[1], reference);
}

/// A spool past its cap leaves events out. The stream says how many on the invocation page, in
/// build metadata and in `buck2-invocation.json`, and still ends with the command's outcome.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_spool_reports_what_it_left_out() {
    let (endpoint, streams) = serve_recording(false, None).await;
    let client = client_for(&endpoint, BesEventFormat::Bazel);
    let dir = tempfile::tempdir().unwrap();
    let trace_id = TraceId::new().to_string();
    let messages = command(&trace_id, 1_000);
    // The header and about a hundred of the messages fit.
    let cap = messages[..100]
        .iter()
        .map(|m| m.len() as u64 + 2)
        .sum::<u64>();
    let (mut writer, source) = spool_in(dir.path(), cap);
    let mut left_out = 0;
    for m in &messages {
        let progress = buck2_cli_proto::CommandProgress::decode(m.as_slice()).unwrap();
        if !writer.append(m, ends_the_command(&progress)) {
            left_out += 1;
        }
    }
    writer.close();
    assert!(left_out > 800, "{left_out}");
    assert_eq!(source.not_spooled().messages, left_out);

    let report = client
        .publish(source, &trace_id)
        .finish(Duration::from_secs(30))
        .await;
    assert!(report.is_complete(), "{report:?}");
    let events = bazel_events(&streams.lock().unwrap()[0]);
    let metadata = events
        .iter()
        .find_map(|event| match &event.payload {
            Some(Payload::BuildMetadata(metadata))
                if metadata.metadata.contains_key("BES_EVENTS_NOT_SPOOLED") =>
            {
                Some(metadata.metadata.clone())
            }
            _ => None,
        })
        .expect("build metadata that says what the spool left out");
    assert_eq!(metadata["BES_EVENTS_NOT_SPOOLED"], left_out.to_string());
    let logs: Vec<serde_json::Value> = events
        .iter()
        .filter_map(|event| match &event.payload {
            Some(Payload::BuildToolLogs(logs)) => Some(logs),
            _ => None,
        })
        .flat_map(|logs| logs.log.iter())
        .filter(|file| file.name == "buck2-invocation.json")
        .filter_map(|file| match &file.file {
            Some(bazel_bep_proto::build_event_stream::file::File::Contents(contents)) => {
                serde_json::from_slice(contents).ok()
            }
            _ => None,
        })
        .collect();
    assert!(!logs.is_empty());
    for log in logs {
        assert_eq!(
            log["bes_spool"]["events_not_spooled"],
            serde_json::json!(left_out),
            "{log}"
        );
    }
    assert!(
        events
            .iter()
            .any(|event| matches!(event.payload, Some(Payload::Finished(_)))),
        "the command's own BuildFinished, kept past the cap"
    );
}

/// The spool is read as it is written: a stream sends a running command's events without
/// waiting for its end, and a stream with nothing to send opens no connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_commands_events_are_sent_as_they_are_spooled() {
    let (endpoint, streams) = serve_recording(true, None).await;
    let client = client_for(&endpoint, BesEventFormat::Buck);
    let dir = tempfile::tempdir().unwrap();
    let (mut writer, source) = spool_in(dir.path(), u64::MAX);
    let trace_id = TraceId::new().to_string();
    let publication = client.publish(source, &trace_id);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(streams.lock().unwrap().is_empty(), "no event, no stream");

    for (i, m) in command(&trace_id, 3).iter().take(3).enumerate() {
        writer.append(m, false);
        let arrived = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if publication.report().acked > i as u64 {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            arrived.is_ok(),
            "event {i} was not sent while the command ran"
        );
    }
    writer.close();
    let report = publication.finish(Duration::from_secs(10)).await;
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(
        sequence_numbers(&streams.lock().unwrap()[0]),
        vec![1, 2, 3, 4]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn daemon_scoped_and_other_invocations_events_are_not_streamed() {
    let (endpoint, streams) = serve_recording(false, None).await;
    let client = client_for(&endpoint, BesEventFormat::Buck);
    let dir = tempfile::tempdir().unwrap();
    let trace_id = TraceId::new().to_string();
    let mut messages = command(&trace_id, 2);
    messages.insert(1, message(&TraceId::null().to_string(), 9, console_data(9)));
    messages.insert(1, message(&TraceId::new().to_string(), 8, console_data(8)));
    let report = client
        .publish(closed_spool(dir.path(), &messages), &trace_id)
        .finish(Duration::from_secs(10))
        .await;
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.other_invocation_events, 1);
    // The command's start, its two lines, its end and record, and the finish.
    assert_eq!(
        sequence_numbers(&streams.lock().unwrap()[0]),
        vec![1, 2, 3, 4, 5, 6]
    );
}

/// Fails every stream with `code`, and counts the streams opened.
struct BesThatFailsEveryStream {
    opens: Arc<std::sync::atomic::AtomicUsize>,
    code: tonic::Code,
}

#[tonic::async_trait]
impl PublishBuildEvent for BesThatFailsEveryStream {
    async fn publish_lifecycle_event(
        &self,
        _request: tonic::Request<PublishLifecycleEventRequest>,
    ) -> Result<tonic::Response<()>, Status> {
        Err(Status::new(self.code, "refused by the test server"))
    }

    type PublishBuildToolEventStreamStream =
        ReceiverStream<Result<PublishBuildToolEventStreamResponse, Status>>;

    async fn publish_build_tool_event_stream(
        &self,
        _request: tonic::Request<tonic::Streaming<PublishBuildToolEventStreamRequest>>,
    ) -> Result<tonic::Response<Self::PublishBuildToolEventStreamStream>, Status> {
        self.opens.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(Status::new(self.code, "refused by the test server"))
    }
}

async fn publish_to_a_server_failing_with(code: tonic::Code) -> (DrainReport, usize) {
    let (listener, endpoint) = listen().await;
    let opens = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    serve(
        listener,
        BesThatFailsEveryStream {
            opens: opens.clone(),
            code,
        },
    );
    let client = client_for(&endpoint, BesEventFormat::Buck);
    let dir = tempfile::tempdir().unwrap();
    let trace_id = TraceId::new().to_string();
    let report = client
        .publish(closed_spool(dir.path(), &command(&trace_id, 10)), &trace_id)
        .finish(Duration::from_secs(20))
        .await;
    (report, opens.load(std::sync::atomic::Ordering::SeqCst))
}

/// A refusal of the helper's credentials is not answered by redialling: against one BuildBuddy
/// deployment the in-daemon sink once redialled 30 to 117 times in 10 to 15 s. PERMISSION_DENIED
/// and INVALID_ARGUMENT are not retried either, as Bazel retries neither
/// (NON_RETRYABLE_STATUS_CODES in bazelbuild/bazel src/main/java/com/google/devtools/build/lib/
/// buildeventservice/client/BuildEventServiceGrpcClient.java).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_the_server_refuses_for_good_is_not_sent_again() {
    for code in [
        tonic::Code::Unauthenticated,
        tonic::Code::PermissionDenied,
        tonic::Code::InvalidArgument,
    ] {
        let (report, opens) = publish_to_a_server_failing_with(code).await;
        assert_eq!(opens, 1, "{code:?}");
        assert!(!report.is_complete(), "{code:?}");
        assert_eq!(report.attempts, 1, "{code:?}");
        assert!(report.error.is_some(), "{code:?}");
    }
}

/// A server that refuses every stream, and records the `authorization` each one carried.
struct BesThatRefusesEveryCredential {
    authorizations: Arc<Mutex<Vec<String>>>,
}

#[tonic::async_trait]
impl PublishBuildEvent for BesThatRefusesEveryCredential {
    async fn publish_lifecycle_event(
        &self,
        _request: tonic::Request<PublishLifecycleEventRequest>,
    ) -> Result<tonic::Response<()>, Status> {
        Err(Status::unauthenticated("refused by the test server"))
    }

    type PublishBuildToolEventStreamStream =
        ReceiverStream<Result<PublishBuildToolEventStreamResponse, Status>>;

    async fn publish_build_tool_event_stream(
        &self,
        request: tonic::Request<tonic::Streaming<PublishBuildToolEventStreamRequest>>,
    ) -> Result<tonic::Response<Self::PublishBuildToolEventStreamStream>, Status> {
        let authorization = request
            .metadata()
            .get("authorization")
            .map(|v| v.to_str().unwrap().to_owned())
            .unwrap_or_default();
        self.authorizations.lock().unwrap().push(authorization);
        Err(Status::unauthenticated("refused by the test server"))
    }
}

/// A helper that prints a new bearer on each run: `Bearer 1`, then `Bearer 2`.
#[cfg(unix)]
fn counting_helper(dir: &Path) -> CredentialHelperSettings {
    let count = dir.join("count");
    let script = dir.join("helper.sh");
    std::fs::write(
        &script,
        format!(
            "cat > /dev/null\nn=$(( $(cat {count} 2>/dev/null || echo 0) + 1 ))\necho $n > {count}\necho \"{{\\\"headers\\\": {{\\\"authorization\\\": [\\\"Bearer $n\\\"]}}}}\"\n",
            count = count.display()
        ),
    )
    .unwrap();
    CredentialHelperSettings {
        command_line: format!("/bin/sh {}", script.display()),
        timeout: None,
        cache_duration: None,
    }
}

/// A credential helper's token can expire while a stream runs, so a refusal of its credentials
/// asks the helper afresh and opens the stream once more; a second refusal ends the stream, as
/// fresh credentials did not help.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_helper_credentials_are_refreshed_once() {
    let (listener, endpoint) = listen().await;
    let authorizations = Arc::new(Mutex::new(Vec::new()));
    serve(
        listener,
        BesThatRefusesEveryCredential {
            authorizations: authorizations.clone(),
        },
    );
    let dir = tempfile::tempdir().unwrap();
    let config = BesConfig {
        bes_backend: Some(endpoint.replacen("http://", "grpc://", 1)),
        bes_headers: vec![("authorization".to_owned(), "Bearer configured".to_owned())],
        bes_credential_helper: Some(counting_helper(dir.path())),
        retry_backoff: Duration::from_millis(20),
        retry_window: Duration::from_secs(5),
        grpc_timeout: Duration::from_secs(2),
        event_format: BesEventFormat::Buck,
        ..BesConfig::default()
    };
    // SAFETY: `BesClient::new` ignores the token, which outside fbcode stands for nothing.
    let client = BesClient::new(unsafe { fbinit::assume_init() }, config).expect("client");
    let trace_id = TraceId::new().to_string();
    let report = client
        .publish(closed_spool(dir.path(), &command(&trace_id, 10)), &trace_id)
        .finish(Duration::from_secs(20))
        .await;
    assert!(!report.is_complete());
    assert_eq!(report.attempts, 2);
    assert_eq!(
        *authorizations.lock().unwrap(),
        vec!["Bearer 1".to_owned(), "Bearer 2".to_owned()]
    );
}

#[cfg(unix)]
#[tokio::test]
async fn helper_headers_replace_configured_headers_of_the_same_name() {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("helper.sh");
    std::fs::write(
        &script,
        "cat > /dev/null\necho '{\"headers\": {\"authorization\": [\"Bearer helper\"], \"x-multi\": [\"a\", \"b\"]}}'\n",
    )
    .unwrap();
    let helper = CredentialHelper::new(
        vec!["/bin/sh".to_owned(), script.to_str().unwrap().to_owned()],
        None,
        None,
    )
    .unwrap();
    let headers = vec![
        ("authorization".to_owned(), "Bearer configured".to_owned()),
        ("x-configured".to_owned(), "kept".to_owned()),
    ];
    let mut request = tonic::Request::new(());
    attach_headers(
        &mut request,
        &headers,
        Some(&helper),
        "grpcs://bes.example.com:443",
    )
    .await
    .unwrap();
    let metadata = request.metadata();
    let all = |name: &str| {
        metadata
            .get_all(name)
            .iter()
            .map(|v| v.to_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(all("authorization"), ["Bearer helper"]);
    assert_eq!(all("x-configured"), ["kept"]);
    assert_eq!(all("x-multi"), ["a", "b"]);
}

/// A server that keeps failing the stream is retried until the retry window passes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_failing_for_the_retry_window_is_given_up() {
    let started = Instant::now();
    let (report, opens) = publish_to_a_server_failing_with(tonic::Code::Unavailable).await;
    assert!(!report.is_complete());
    assert!(opens > 1, "{opens}");
    assert_eq!(report.attempts as usize, opens);
    // The window is 5 s; the last attempt falls on its edge.
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
}

fn serve_silence() -> std::net::SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let address = listener.local_addr().expect("local addr");
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for connection in listener.incoming().flatten() {
            held.push(connection);
        }
    });
    address
}

/// A peer that accepts the connection and then says nothing holds a TLS handshake for as long
/// as TCP stays up unless the whole connection is bounded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bes_server_that_accepts_and_says_nothing_does_not_hold_the_stream() {
    let address = serve_silence();
    let client = client_for(&format!("http://{address}"), BesEventFormat::Buck);
    let client = BesClient {
        connection: ConnectionConfig {
            endpoint: format!("https://{address}"),
            ..client.connection
        },
        ..client
    };
    let dir = tempfile::tempdir().unwrap();
    let trace_id = TraceId::new().to_string();
    let started = Instant::now();
    let report = client
        .publish(closed_spool(dir.path(), &command(&trace_id, 1)), &trace_id)
        .finish(Duration::from_secs(30))
        .await;
    assert!(!report.is_complete());
    // Each attempt gives up at `grpc_timeout`, 2 s, and the window, 5 s, ends the stream.
    assert!(
        started.elapsed() < Duration::from_secs(15),
        "{:?}",
        started.elapsed()
    );
}

#[derive(Default)]
struct ZeroWindowLog {
    opened: AtomicU64,
    reset: AtomicU64,
}

/// An HTTP/2 peer that grants every stream a send window of 0 (RFC 9113 6.5.2,
/// SETTINGS_INITIAL_WINDOW_SIZE) and never raises it, while it answers PINGs, so keepalive
/// sees a healthy connection and no event ever reaches it.
async fn serve_zero_window() -> (String, Arc<ZeroWindowLog>) {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
        let mut frame = (payload.len() as u32).to_be_bytes()[1..].to_vec();
        frame.extend([kind, flags]);
        frame.extend(stream.to_be_bytes());
        frame.extend(payload);
        frame
    }

    let (listener, endpoint) = listen().await;
    let log = Arc::new(ZeroWindowLog::default());
    let server_log = log.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let log = server_log.clone();
            tokio::spawn(async move {
                let mut preface = [0u8; 24];
                socket.read_exact(&mut preface).await?;
                socket
                    .write_all(&frame(0x4, 0, 0, &[0, 4, 0, 0, 0, 0]))
                    .await?;
                loop {
                    let mut header = [0u8; 9];
                    socket.read_exact(&mut header).await?;
                    let len = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
                    let (kind, flags) = (header[3], header[4]);
                    let mut payload = vec![0u8; len];
                    socket.read_exact(&mut payload).await?;
                    match kind {
                        0x1 => {
                            log.opened.fetch_add(1, Ordering::SeqCst);
                        }
                        0x3 => {
                            log.reset.fetch_add(1, Ordering::SeqCst);
                        }
                        0x4 if flags & 0x1 == 0 => {
                            socket.write_all(&frame(0x4, 0x1, 0, &[])).await?;
                        }
                        0x6 if flags & 0x1 == 0 => {
                            socket.write_all(&frame(0x6, 0x1, 0, &payload)).await?;
                        }
                        _ => {}
                    }
                }
                #[allow(unreachable_code)]
                Ok::<(), std::io::Error>(())
            });
        }
    });
    (endpoint, log)
}

/// A connection that stays up but takes no event, while the command runs and nothing else is
/// sent, is reset within `grpc_timeout` and the stream resumed on a new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_whose_connection_takes_no_event_is_reset() {
    let (endpoint, log) = serve_zero_window().await;
    let client = client_for(&endpoint, BesEventFormat::Buck);
    let dir = tempfile::tempdir().unwrap();
    let (mut writer, source) = spool_in(dir.path(), u64::MAX);
    let trace_id = TraceId::new().to_string();
    let publication = client.publish(source, &trace_id);
    // The first event can go out before the client applies the peer's SETTINGS; hyper then
    // holds the next one while it waits for window, and the third stays queued. tonic
    // encodes the events ready together into one frame, so each is given time to go alone.
    for m in command(&trace_id, 2).iter().take(3) {
        writer.append(m, false);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let started = Instant::now();
    let reset = tokio::time::timeout(Duration::from_secs(10), async {
        while log.reset.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(
        reset.is_ok(),
        "a stream that carried no event stayed open past 10 s (grpc_timeout 2 s)"
    );
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );
    let resumed = tokio::time::timeout(Duration::from_secs(5), async {
        while log.opened.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(
        resumed.is_ok(),
        "the stream was not resumed on a new connection"
    );
    drop(writer);
    drop(publication);
}

/// The Bazel converter holds back what comes before a command's start. A stream opened for no
/// event is one BuildBuddy cannot end at shutdown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_stream_opens_for_events_the_converter_holds_back() {
    let (endpoint, log) = serve_zero_window().await;
    let client = client_for(&endpoint, BesEventFormat::Bazel);
    let dir = tempfile::tempdir().unwrap();
    let trace_id = TraceId::new().to_string();
    let report = client
        .publish(
            closed_spool(
                dir.path(),
                &[message(
                    &trace_id,
                    1,
                    buck2_data::buck_event::Data::Instant(buck2_data::InstantEvent {
                        data: Some(buck2_data::instant_event::Data::VersionControlRevision(
                            buck2_data::VersionControlRevision::default(),
                        )),
                    }),
                )],
            ),
            &trace_id,
        )
        .finish(Duration::from_secs(10))
        .await;
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.events, 0);
    assert_eq!(log.opened.load(Ordering::SeqCst), 0);
}

/// A `buck2 test //pkg/...` in Bazel format: the second test target is discovered after the
/// first target's results set off the PatternExpanded, and its per-test result follows its
/// run's span end, as buck2's test runner sends them. BuildBuddy's target tracker reads only
/// announced targets (target_tracker.go at v2.310.0), so the server must see the late target
/// announced before its TargetConfigured, and its TestSummary.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_test_target_reaches_the_server_announced_with_its_summary() {
    let (endpoint, streams) = serve_recording(false, None).await;
    let client = client_for(&endpoint, BesEventFormat::Bazel);
    let trace_id = TraceId::new().to_string();
    let target = |name: &str| buck2_data::ConfiguredTargetLabel {
        label: Some(buck2_data::TargetLabel {
            package: "root//pkg".to_owned(),
            name: name.to_owned(),
        }),
        configuration: Some(buck2_data::Configuration {
            full_name: "cfg".to_owned(),
        }),
        execution_configuration: None,
    };
    // The span's end, which the helper's filter passes; it drops the span's start.
    let discovery = |name: &str| {
        buck2_data::buck_event::Data::SpanEnd(buck2_data::SpanEndEvent {
            data: Some(buck2_data::span_end_event::Data::TestDiscovery(Box::new(
                buck2_data::TestDiscoveryEnd {
                    suite_name: name.to_owned(),
                    target_label: Some(target(name)),
                    ..Default::default()
                },
            ))),
            ..Default::default()
        })
    };
    let run_end = |name: &str| {
        buck2_data::buck_event::Data::SpanEnd(buck2_data::SpanEndEvent {
            data: Some(buck2_data::span_end_event::Data::TestRun(Box::new(
                buck2_data::TestRunEnd {
                    suite: Some(buck2_data::TestSuite {
                        suite_name: name.to_owned(),
                        test_names: Vec::new(),
                        target_label: Some(target(name)),
                        labels: Vec::new(),
                    }),
                    command_report: Some(buck2_data::CommandExecution {
                        details: Some(buck2_data::CommandExecutionDetails {
                            signed_exit_code: Some(0),
                            ..Default::default()
                        }),
                        status: Some(buck2_data::command_execution::Status::Success(
                            buck2_data::command_execution::Success {},
                        )),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ))),
            ..Default::default()
        })
    };
    let case = |name: &str| {
        buck2_data::buck_event::Data::Instant(buck2_data::InstantEvent {
            data: Some(buck2_data::instant_event::Data::TestResult(
                buck2_data::TestResult {
                    name: format!("root//pkg:{name}"),
                    status: buck2_data::TestStatus::Pass as i32,
                    target_label: Some(target(name)),
                    ..Default::default()
                },
            )),
        })
    };
    let data = [
        buck2_data::buck_event::Data::SpanStart(buck2_data::SpanStartEvent {
            data: Some(buck2_data::span_start_event::Data::Command(
                buck2_data::CommandStart {
                    cli_args: vec![
                        "buck2".to_owned(),
                        "test".to_owned(),
                        "//pkg/...".to_owned(),
                    ],
                    data: Some(buck2_data::command_start::Data::Test(
                        buck2_data::TestCommandStart {},
                    )),
                    ..Default::default()
                },
            )),
        }),
        buck2_data::buck_event::Data::Instant(buck2_data::InstantEvent {
            data: Some(buck2_data::instant_event::Data::TargetPatterns(
                buck2_data::ParsedTargetPatterns {
                    target_patterns: vec![buck2_data::TargetPattern {
                        value: "//pkg/...".to_owned(),
                    }],
                },
            )),
        }),
        discovery("first"),
        run_end("first"),
        case("first"),
        discovery("second"),
        run_end("second"),
        case("second"),
        buck2_data::buck_event::Data::Instant(buck2_data::InstantEvent {
            data: Some(buck2_data::instant_event::Data::EndOfTestResults(
                buck2_data::EndOfTestResults::default(),
            )),
        }),
        command_end_data(),
        invocation_record_data(),
    ];
    let messages: Vec<Vec<u8>> = data
        .into_iter()
        .enumerate()
        .map(|(i, data)| message(&trace_id, i as u64 + 1, data))
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let report = client
        .publish(closed_spool(dir.path(), &messages), &trace_id)
        .finish(Duration::from_secs(10))
        .await;
    assert!(report.is_complete(), "{report:?}");

    let events = bazel_events(&streams.lock().unwrap()[0]);
    let configured_second = |id: &bazel_bep_proto::build_event_stream::BuildEventId| matches!(id.id.as_ref(), Some(Id::TargetConfigured(c)) if c.label.ends_with(":second"));
    let announced = events
        .iter()
        .position(|e| {
            matches!(e.payload, Some(Payload::Expanded(_)))
                && e.children.iter().any(configured_second)
        })
        .expect("a PatternExpanded announcing the second test target");
    let configured = events
        .iter()
        .position(|e| e.id.as_ref().is_some_and(configured_second))
        .expect("the second target's TargetConfigured");
    assert!(announced < configured);
    assert!(
        events.iter().any(|e| matches!(
            e.id.as_ref().and_then(|id| id.id.as_ref()),
            Some(Id::TestSummary(summary)) if summary.label.ends_with(":second")
        )),
        "no TestSummary for the second test target reached the server"
    );
}

/// A command whose end never reached the spool still ends on the server, as interrupted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_without_the_commands_end_ends_interrupted() {
    let (endpoint, streams) = serve_recording(false, None).await;
    let client = client_for(&endpoint, BesEventFormat::Bazel);
    let dir = tempfile::tempdir().unwrap();
    let trace_id = TraceId::new().to_string();
    let mut messages = command(&trace_id, 3);
    messages.truncate(4);
    let report = client
        .publish(closed_spool(dir.path(), &messages), &trace_id)
        .finish(Duration::from_secs(10))
        .await;
    assert!(report.is_complete(), "{report:?}");
    let events = bazel_events(&streams.lock().unwrap()[0]);
    let finished = events
        .iter()
        .find_map(|event| match &event.payload {
            Some(Payload::Finished(finished)) => Some(finished.clone()),
            _ => None,
        })
        .expect("a BuildFinished");
    assert_eq!(
        finished.exit_code.map(|code| code.name),
        Some("INTERRUPTED".to_owned())
    );
}

/// A server that never acknowledges does not hold the helper past the wait it is given, and
/// the report says how far the stream got.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wait_for_a_server_that_never_acknowledges_ends_at_its_timeout() {
    struct Silent;
    #[tonic::async_trait]
    impl PublishBuildEvent for Silent {
        async fn publish_lifecycle_event(
            &self,
            _request: tonic::Request<PublishLifecycleEventRequest>,
        ) -> Result<tonic::Response<()>, Status> {
            Ok(tonic::Response::new(()))
        }

        type PublishBuildToolEventStreamStream =
            ReceiverStream<Result<PublishBuildToolEventStreamResponse, Status>>;

        async fn publish_build_tool_event_stream(
            &self,
            request: tonic::Request<tonic::Streaming<PublishBuildToolEventStreamRequest>>,
        ) -> Result<tonic::Response<Self::PublishBuildToolEventStreamStream>, Status> {
            let mut inbound = request.into_inner();
            let (tx, rx) = mpsc::channel(1);
            tokio::spawn(async move {
                while let Ok(Some(_)) = inbound.message().await {}
                // Holds the stream open without a word.
                tokio::time::sleep(Duration::from_secs(3600)).await;
                drop(tx);
            });
            Ok(tonic::Response::new(ReceiverStream::new(rx)))
        }
    }
    let (listener, endpoint) = listen().await;
    serve(listener, Silent);
    let client = client_for(&endpoint, BesEventFormat::Buck);
    let dir = tempfile::tempdir().unwrap();
    let trace_id = TraceId::new().to_string();
    let started = Instant::now();
    let report = client
        .publish(closed_spool(dir.path(), &command(&trace_id, 5)), &trace_id)
        .finish(Duration::from_secs(1))
        .await;
    assert!(started.elapsed() < Duration::from_secs(3));
    assert!(!report.is_complete());
    assert_eq!(report.events, 9);
    assert_eq!(report.unacked_events(), 9);
    assert!(report.error.is_some());
}

/// BuildBuddy's coverage card reads test.lcov from a TestResult only through a `bytestream://`
/// URI (app/target/target_test_coverage_card.tsx at v2.310.0). A remote test's output file is a
/// digest of a blob already in the CAS, so it is named there; a file with contents is left alone.
#[test]
fn test_outputs_with_a_digest_are_named_in_the_cas() {
    use bazel_bep_proto::build_event_stream::File;
    use bazel_bep_proto::build_event_stream::file;

    let hash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let mut event = bazel_bep_proto::build_event_stream::BuildEvent {
        payload: Some(Payload::TestResult(
            bazel_bep_proto::build_event_stream::TestResult {
                test_action_output: vec![
                    File {
                        name: "test.log".to_owned(),
                        file: Some(file::File::Contents(b"log".to_vec())),
                        ..Default::default()
                    },
                    File {
                        name: "test.lcov".to_owned(),
                        digest: format!("{hash}:42"),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
        )),
        ..Default::default()
    };
    CasUri {
        authority: "cas.example:443".to_owned(),
        instance_name: "main".to_owned(),
    }
    .name_test_outputs(&mut event);
    let Some(Payload::TestResult(result)) = event.payload else {
        panic!("expected a test result");
    };
    assert_eq!(
        result.test_action_output[1].file,
        Some(file::File::Uri(format!(
            "bytestream://cas.example:443/main/blobs/{hash}/42"
        )))
    );
    assert_eq!(result.test_action_output[1].length, 42);
    assert_eq!(
        result.test_action_output[0].file,
        Some(file::File::Contents(b"log".to_vec()))
    );
}

/// A CAS that records each Write's resource name and bytes, or refuses every Write.
#[derive(Clone, Default)]
struct FakeCas {
    refuse: bool,
    writes: Arc<Mutex<Vec<(String, Vec<u8>)>>>,
}

#[tonic::async_trait]
impl ByteStream for FakeCas {
    type ReadStream = ReceiverStream<Result<ReadResponse, Status>>;

    async fn read(
        &self,
        _request: tonic::Request<ReadRequest>,
    ) -> Result<tonic::Response<Self::ReadStream>, Status> {
        Err(Status::unimplemented("read"))
    }

    async fn write(
        &self,
        request: tonic::Request<tonic::Streaming<WriteRequest>>,
    ) -> Result<tonic::Response<WriteResponse>, Status> {
        if self.refuse {
            return Err(Status::unavailable("injected CAS failure"));
        }
        let mut inbound = request.into_inner();
        let mut resource_name = String::new();
        let mut data = Vec::new();
        while let Some(request) = inbound.message().await? {
            if resource_name.is_empty() {
                resource_name = request.resource_name;
            }
            data.extend(request.data);
            if request.finish_write {
                break;
            }
        }
        let committed_size = data.len() as i64;
        self.writes.lock().unwrap().push((resource_name, data));
        Ok(tonic::Response::new(WriteResponse { committed_size }))
    }

    async fn query_write_status(
        &self,
        _request: tonic::Request<QueryWriteStatusRequest>,
    ) -> Result<tonic::Response<QueryWriteStatusResponse>, Status> {
        Err(Status::unimplemented("query_write_status"))
    }
}

async fn serve_cas(cas: FakeCas) -> String {
    let (listener, endpoint) = listen().await;
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ByteStreamServer::new(cas))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    endpoint
}

fn uploading_client_for(bes: &str, cas: &str) -> BesClient {
    let backend = cas.replacen("http://", "grpc://", 1);
    let config = BesConfig {
        bes_backend: Some(bes.replacen("http://", "grpc://", 1)),
        retry_backoff: Duration::from_millis(20),
        retry_window: Duration::from_secs(5),
        grpc_timeout: Duration::from_secs(2),
        event_format: BesEventFormat::Bazel,
        artifact_upload: Some(ArtifactUploadConfig {
            cas: CasUri::from_re_address(&backend, Some("main")).unwrap(),
            backend,
            max_bytes: crate::cas_upload::DEFAULT_MAX_BYTES,
        }),
        ..BesConfig::default()
    };
    // SAFETY: as in `client_for`.
    BesClient::new(unsafe { fbinit::assume_init() }, config).expect("client")
}

fn command_profiles(events: &[BazelEvent]) -> Vec<bazel_bep_proto::build_event_stream::File> {
    events
        .iter()
        .filter_map(|event| match &event.payload {
            Some(Payload::BuildToolLogs(logs)) => Some(logs.log.clone()),
            _ => None,
        })
        .flatten()
        .filter(|file| file.name == crate::bazel_converter::COMMAND_PROFILE_NAME)
        .collect()
}

/// The command profile, which BuildBuddy's Timing tab reads only by `bytestream://` URI, reaches
/// the CAS, and the stream names it there. A pass after the first stream failed gives the same
/// events and writes no blob again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_command_profile_is_written_to_the_cas_and_named_by_uri() {
    let trace_id = TraceId::new().to_string();
    let messages = command(&trace_id, 20);
    let cas = FakeCas::default();
    let cas_endpoint = serve_cas(cas.clone()).await;
    let (endpoint, streams) = serve_recording(false, Some(3)).await;
    let client = uploading_client_for(&endpoint, &cas_endpoint);
    let dir = tempfile::tempdir().unwrap();
    let report = client
        .publish(closed_spool(dir.path(), &messages), &trace_id)
        .finish(Duration::from_secs(30))
        .await;
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.artifacts_failed, 0);

    let writes = cas.writes.lock().unwrap().clone();
    assert_eq!(report.artifacts_uploaded, writes.len() as u64);
    let mut hashes: Vec<String> = writes
        .iter()
        .map(|(_, data)| hex::encode(sha2::Sha256::digest(data).as_slice()))
        .collect();
    hashes.sort();
    hashes.dedup();
    assert_eq!(hashes.len(), writes.len(), "each blob is written once");

    let streams = streams.lock().unwrap();
    assert_eq!(streams.len(), 2);
    let profiles = command_profiles(&bazel_events(&streams[1]));
    assert!(!profiles.is_empty());
    let authority = cas_endpoint.trim_start_matches("http://");
    for profile in profiles {
        let Some(bazel_bep_proto::build_event_stream::file::File::Uri(uri)) = &profile.file else {
            panic!("the profile is named by URI: {profile:?}");
        };
        let (_, data) = writes
            .iter()
            .find(|(name, _)| {
                name.ends_with(&format!("/blobs/{}/{}", profile.digest, profile.length))
            })
            .expect("the CAS holds the blob the URI names");
        assert_eq!(
            *uri,
            format!(
                "bytestream://{authority}/main/blobs/{}/{}",
                profile.digest, profile.length
            )
        );
        assert_eq!(data.len() as i64, profile.length);
        let mut json = String::new();
        std::io::Read::read_to_string(
            &mut flate2::read::GzDecoder::new(data.as_slice()),
            &mut json,
        )
        .unwrap();
        assert!(json.contains("traceEvents"), "{json}");
    }
    let names: Vec<&str> = writes.iter().map(|(name, _)| name.as_str()).collect();
    assert!(
        names.iter().all(|name| name.starts_with("main/uploads/")),
        "{names:?}"
    );
}

/// A Write that fails leaves its file inline, counted, and the stream ends as it would have.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_whose_write_fails_is_sent_inline_and_counted() {
    let trace_id = TraceId::new().to_string();
    let messages = command(&trace_id, 5);
    let cas = FakeCas {
        refuse: true,
        ..FakeCas::default()
    };
    let cas_endpoint = serve_cas(cas).await;
    let (endpoint, streams) = serve_recording(false, None).await;
    let client = uploading_client_for(&endpoint, &cas_endpoint);
    let dir = tempfile::tempdir().unwrap();
    let report = client
        .publish(closed_spool(dir.path(), &messages), &trace_id)
        .finish(Duration::from_secs(30))
        .await;
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.artifacts_uploaded, 0);
    assert!(report.artifacts_failed > 0, "{report:?}");
    let profiles = command_profiles(&bazel_events(&streams.lock().unwrap()[0]));
    assert!(!profiles.is_empty());
    for profile in profiles {
        assert!(
            matches!(
                profile.file,
                Some(bazel_bep_proto::build_event_stream::file::File::Contents(_))
            ),
            "{profile:?}"
        );
    }
}
