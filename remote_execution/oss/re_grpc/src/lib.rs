/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

#![allow(clippy::needless_update)]

mod casd_autostart;
mod client;
mod digest;
mod error;
mod grpc;
mod metadata;
mod request;
mod response;
mod shared_cache;
mod stats;
#[cfg(test)]
mod testing;
#[cfg(test)]
mod tests;
mod unix_socket;

use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering;

pub use casd_autostart::PID_HEADER;
pub use casd_autostart::UPSTREAM_CREDENTIALS_HEADER;
pub use casd_autostart::UPSTREAM_HEADER;
pub use casd_autostart::UPSTREAM_INSTANCE_NAME_HEADER;
pub use casd_autostart::UPSTREAM_TLS_HEADER;
pub use casd_autostart::upstream_credentials_fingerprint;
pub use client::*;
pub use error::*;
pub use grpc::*;
pub use metadata::*;
pub use request::*;
pub use response::*;
pub use shared_cache::SharedCasCache;
pub use shared_cache::probe_reflink;
pub use stats::CasTransfers;
pub use stats::CasTransportCounts;

use crate::stats::CasTransportStats;

/// The global version of the network stats full of atomics
#[derive(Default, Debug)]
struct NetworkStatisticsGlobal {
    uploaded: AtomicI64,
    downloaded: AtomicI64,
    cas_transport: Arc<CasTransportStats>,
}

static NETWORK_STATS: OnceLock<Arc<NetworkStatisticsGlobal>> = OnceLock::new();

fn get_network_stats_global() -> Arc<NetworkStatisticsGlobal> {
    Arc::clone(NETWORK_STATS.get_or_init(|| Arc::new(NetworkStatisticsGlobal::default())))
}

pub fn get_network_stats() -> anyhow::Result<NetworkStatisticsResponse> {
    let g = get_network_stats_global();
    Ok(NetworkStatisticsResponse {
        uploaded: g.uploaded.load(Ordering::Relaxed),
        downloaded: g.downloaded.load(Ordering::Relaxed),
        cas_transport: g.cas_transport.counts(),
        ..Default::default()
    })
}
