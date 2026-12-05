/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! What a stream's publication reports when it ends or is given up on.

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DrainReport {
    /// The server acknowledged every event of the stream, its finish included.
    pub complete: bool,
    /// The stream's events so far: its highest sequence number.
    pub events: u64,
    /// The highest sequence number the server acknowledged.
    pub acked: u64,
    /// The spool offset just past the last message whose events the server acknowledged.
    pub acked_spool_offset: u64,
    pub attempts: u64,
    pub transport_opens: u64,
    /// The spool's events the stream carries, after the filter, on its furthest pass.
    pub events_offered: u64,
    /// Events of another invocation than the stream's, which it does not carry.
    pub other_invocation_events: u64,
    /// Inline files written to the CAS, which the stream names by URI, counted once a blob.
    pub artifacts_uploaded: u64,
    /// Inline files whose Write failed, which the stream carries inline, counted once a blob.
    pub artifacts_failed: u64,
    /// The last failure, if any.
    pub error: Option<String>,
}

impl DrainReport {
    pub fn is_complete(&self) -> bool {
        self.complete
    }

    pub fn unacked_events(&self) -> u64 {
        self.events.saturating_sub(self.acked)
    }
}
