/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! Which failures of a real tonic channel count as a broken connection, the
//! client's cue to replace it, and which are answers of the server.

use std::future::Future;

use http_body_util::Empty;
use hyper_util::rt::TokioExecutor;
use hyper_util::rt::TokioIo;
use prost::bytes::Bytes;
use re_grpc_proto::build::bazel::remote::execution::v2::GetCapabilitiesRequest;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tonic::transport::Endpoint;

use super::*;

/// The error of a `GetCapabilities` call to a server that handles each
/// connection with `handle`.
async fn call_failing_with<F, Fut>(handle: F) -> anyhow::Error
where
    F: Fn(TcpStream) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            tokio::spawn(handle(tcp));
        }
    });
    call(&format!("http://{address}")).await
}

async fn call(address: &str) -> anyhow::Error {
    let channel = Endpoint::from_shared(address.to_owned())
        .unwrap()
        .connect_lazy();
    let status = tokio::time::timeout(
        Duration::from_secs(10),
        CapabilitiesClient::new(channel).get_capabilities(GetCapabilitiesRequest::default()),
    )
    .await
    .expect("the call ends")
    .expect_err("the call fails");
    anyhow::Error::from(status)
}

fn assert_broken(err: &anyhow::Error) {
    assert!(is_broken_connection_error(err), "{err:?}");
    let status = err.downcast_ref::<tonic::Status>().unwrap();
    assert_eq!(
        re_client_error_from_tonic_status(status).group,
        TCodeReasonGroup::RE_CONNECTION,
        "{err:?}"
    );
}

fn assert_not_broken(err: &anyhow::Error) {
    assert!(!is_broken_connection_error(err), "{err:?}");
    let status = err.downcast_ref::<tonic::Status>().unwrap();
    assert_ne!(
        re_client_error_from_tonic_status(status).group,
        TCodeReasonGroup::RE_CONNECTION,
        "{err:?}"
    );
}

#[tokio::test]
async fn test_nothing_listening_breaks_the_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);

    let err = call(&format!("http://{address}")).await;
    assert_broken(&err);
}

#[tokio::test]
async fn test_a_connection_closed_before_the_handshake_is_broken() {
    let err = call_failing_with(|tcp| async move { drop(tcp) }).await;
    assert_broken(&err);
}

/// Whether a connection that closes early fails the request with an I/O error
/// or with hyper cancelling it is a race, so this forces the second.
#[tokio::test]
async fn test_a_request_still_queued_when_its_connection_closes_is_broken() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tcp = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (mut sender, connection) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tcp))
            .await
            .unwrap();
    let response = sender.send_request(http::Request::new(Empty::<Bytes>::new()));
    drop(connection);
    let err = response.await.expect_err("the connection is gone");
    assert!(err.is_canceled(), "{err:?}");
    assert_broken(&anyhow::Error::from(tonic::Status::from_error(Box::new(
        err,
    ))));
}

#[tokio::test]
async fn test_a_connection_closed_under_a_request_is_broken() {
    let err = call_failing_with(|tcp| async move {
        let mut connection = h2::server::handshake(tcp).await.unwrap();
        let request = connection.accept().await;
        drop(request);
        drop(connection);
    })
    .await;
    assert_broken(&err);
}

/// Speaks just enough HTTP/2 to take a request, and then answers frames with
/// `answer` until the client closes the connection. Reading to the end keeps
/// the connection from being reset, as closing it with unread data would.
async fn frames(mut tcp: TcpStream, answer: impl Fn(u8, u8, &[u8]) -> Option<(u8, u8, Vec<u8>)>) {
    const SETTINGS: u8 = 0x4;

    let mut preface = [0; 24];
    tcp.read_exact(&mut preface).await.unwrap();
    write_frame(&mut tcp, SETTINGS, 0, &[]).await.unwrap();
    let mut header = [0; 9];
    while tcp.read_exact(&mut header).await.is_ok() {
        let len = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
        let mut payload = vec![0; len];
        if tcp.read_exact(&mut payload).await.is_err() {
            break;
        }
        if let Some((kind, flags, payload)) = answer(header[3], header[4], &payload) {
            if write_frame(&mut tcp, kind, flags, &payload).await.is_err() {
                break;
            }
        }
    }
}

/// Writes a frame for stream 0, the connection.
async fn write_frame(tcp: &mut TcpStream, kind: u8, flags: u8, payload: &[u8]) -> io::Result<()> {
    let mut frame = (payload.len() as u32).to_be_bytes()[1..].to_vec();
    frame.extend_from_slice(&[kind, flags, 0, 0, 0, 0]);
    frame.extend_from_slice(payload);
    tcp.write_all(&frame).await
}

const HEADERS: u8 = 0x1;
const SETTINGS: u8 = 0x4;
const GOAWAY: u8 = 0x7;
const ACK: u8 = 0x1;

#[tokio::test]
async fn test_a_goaway_with_an_error_breaks_the_connection() {
    let err = call_failing_with(|tcp| {
        frames(tcp, |kind, flags, _| match (kind, flags & ACK) {
            (SETTINGS, 0) => Some((SETTINGS, ACK, Vec::new())),
            // Last stream ID 0 and INTERNAL_ERROR.
            (HEADERS, _) => {
                let mut goaway = vec![0; 4];
                goaway.extend_from_slice(&u32::from(h2::Reason::INTERNAL_ERROR).to_be_bytes());
                Some((GOAWAY, 0, goaway))
            }
            _ => None,
        })
    })
    .await;
    assert_broken(&err);
}

/// A connection that does not answer the keep-alive pings is given up on.
#[tokio::test]
async fn test_a_connection_that_stops_answering_is_broken() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            // Acknowledges the settings, and then neither answers the request
            // nor the pings.
            tokio::spawn(frames(tcp, |kind, flags, _| match (kind, flags & ACK) {
                (SETTINGS, 0) => Some((SETTINGS, ACK, Vec::new())),
                _ => None,
            }));
        }
    });
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .http2_keep_alive_interval(Duration::from_millis(100))
        .keep_alive_timeout(Duration::from_millis(100))
        .connect_lazy();
    let status = tokio::time::timeout(
        Duration::from_secs(10),
        CapabilitiesClient::new(channel).get_capabilities(GetCapabilitiesRequest::default()),
    )
    .await
    .expect("the call ends")
    .expect_err("the call fails");
    assert_broken(&anyhow::Error::from(status));
}

/// A reset ends one request, and leaves the connection to the others.
#[tokio::test]
async fn test_a_reset_request_leaves_the_connection() {
    let err = call_failing_with(|tcp| async move {
        let mut connection = h2::server::handshake(tcp).await.unwrap();
        if let Some(Ok((_request, mut respond))) = connection.accept().await {
            respond.send_reset(h2::Reason::INTERNAL_ERROR);
        }
        while connection.accept().await.is_some() {}
    })
    .await;
    assert_not_broken(&err);
}

/// What a server says is its own, even when it talks of connections, as a
/// proxy in front of the server may.
#[tokio::test]
async fn test_a_status_from_the_server_leaves_the_connection() {
    let err = call_failing_with(|tcp| async move {
        let mut connection = h2::server::handshake(tcp).await.unwrap();
        if let Some(Ok((_request, mut respond))) = connection.accept().await {
            let response = http::Response::builder()
                .header("content-type", "application/grpc")
                .header("grpc-status", "14")
                .header("grpc-message", "upstream connect error: connection reset")
                .body(())
                .unwrap();
            respond.send_response(response, true).unwrap();
        }
        while connection.accept().await.is_some() {}
    })
    .await;
    let status = err.downcast_ref::<tonic::Status>().unwrap();
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    assert_not_broken(&err);
    assert!(is_retryable_grpc_error(&err));
}

fn exhausted(details: Vec<::prost_types::Any>) -> tonic::Status {
    let rpc_status = Status {
        code: tonic::Code::ResourceExhausted as i32,
        message: "out of quota".to_owned(),
        details,
    };
    tonic::Status::with_details(
        tonic::Code::ResourceExhausted,
        "out of quota",
        rpc_status.encode_to_vec().into(),
    )
}

#[test]
fn test_a_quota_failure_detail_makes_a_quota_error() {
    let status = exhausted(vec![::prost_types::Any {
        type_url: QUOTA_FAILURE_TYPE_URL.to_owned(),
        value: Vec::new(),
    }]);
    assert_eq!(
        re_client_error_from_tonic_status(&status).group,
        TCodeReasonGroup::USER_QUOTA
    );
}

#[test]
fn test_a_message_alone_makes_no_quota_error() {
    for status in [
        exhausted(Vec::new()),
        tonic::Status::resource_exhausted("out of quota"),
    ] {
        assert_eq!(
            re_client_error_from_tonic_status(&status).group,
            TCodeReasonGroup::UNKNOWN
        );
    }
}
