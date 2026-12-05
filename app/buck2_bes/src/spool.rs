/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! The file a forwarding helper appends every message of its command to, and from which its
//! BES sender reads them.
//!
//! The daemon writes a helper each event of a command over an unbounded channel and then a pipe
//! (`buck2_event_forwarding`), so a helper that reads slower than events arrive makes the daemon
//! hold them, and one that drops them loses them: the bounded queue this file replaces dropped
//! 351,246 events of a warm 80,699-target build, whose ~900,000 events arrived in ~8 s. The
//! helper's reader only appends here, which never waits on the network, and the sender reads in
//! order at the network's pace, from the start again when a stream has to be resumed.
//!
//! The file is an uncompressed buck2 event log (`.pb`): the header, then each
//! `CommandProgress` as the daemon wrote it, every one length-delimited. `buck2 log show` reads
//! it. A frame becomes visible to readers only once the whole of it is written.
//!
//! The one limit is `max_bytes`. Past it a message is not written, and is counted, unless it is
//! one of the few that end the command (its `CommandEnd`, its `InvocationRecord`, its result),
//! which are written past it so that the stream still ends with the command's outcome. Each
//! message written after a run of unwritten ones carries a [`SpoolGap`], so a reader sees where
//! and how much is missing at the same point on every pass.

use std::fs::File;
use std::io;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

/// `[bes] spool_max_bytes` unset: the most a command's spool may hold. The spool is the command's
/// uncompressed event log, which for the 80,699-target build above is a few hundred MB.
pub const DEFAULT_SPOOL_MAX_BYTES: u64 = 4 * 1024 * 1024 * 1024;

/// What was left out of the spool before a point in it, counted from the spool's start.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SpoolGap {
    pub messages: u64,
    pub bytes: u64,
}

impl SpoolGap {
    pub fn is_empty(&self) -> bool {
        self.messages == 0
    }
}

#[derive(Default)]
struct Shared {
    /// The end of the last frame written whole. Readers read up to here.
    published: AtomicU64,
    closed: AtomicBool,
    notify: tokio::sync::Notify,
    /// `(offset, gap)`: the frame at `offset` is the first written after messages that were not,
    /// and `gap` counts every message left out before it. An entry at the spool's final end
    /// counts those left out after its last frame.
    gaps: Mutex<Vec<(u64, SpoolGap)>>,
    not_spooled: Mutex<SpoolGap>,
    /// Bytes of frames written, the header's included.
    spooled_bytes: AtomicU64,
    spooled_messages: AtomicU64,
}

/// Appends a command's messages to its spool. Only the helper's reader of standard input holds
/// one.
pub struct SpoolWriter {
    file: Option<File>,
    path: PathBuf,
    written: u64,
    max_bytes: u64,
    /// The gap since the last frame written.
    pending_gap: SpoolGap,
    total_gap: SpoolGap,
    shared: Arc<Shared>,
    error: Option<String>,
}

/// Opens readers of a spool from its start. Cheap to clone.
#[derive(Clone)]
pub struct SpoolSource {
    path: PathBuf,
    header_end: u64,
    shared: Arc<Shared>,
}

/// One pass over a spool's messages, in order, waiting for the writer as it goes.
pub struct SpoolReader {
    file: File,
    /// Bytes read from `file` and not yet taken, which start at `pos`. The buffer never holds a
    /// byte past `published`: a frame the writer failed part way through is cut off and written
    /// over, so only a published byte is final.
    buf: Vec<u8>,
    taken: usize,
    pos: u64,
    shared: Arc<Shared>,
    next_gap: usize,
}

const READ_CHUNK: usize = 256 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub enum SpoolItem {
    /// The message's bytes, the offset just past its frame, and, when messages were left out
    /// just before it, the count of every one left out since the spool's start.
    Message {
        bytes: Vec<u8>,
        end: u64,
        gap: Option<SpoolGap>,
    },
    /// The writer closed the spool and every frame was read. `gap` is set when messages were left
    /// out after the last frame.
    End { gap: Option<SpoolGap> },
}

fn frame(bytes: &[u8]) -> Vec<u8> {
    let mut framed = Vec::with_capacity(bytes.len() + 10);
    prost::encoding::encode_varint(bytes.len() as u64, &mut framed);
    framed.extend_from_slice(bytes);
    framed
}

impl SpoolWriter {
    /// Creates the spool at `path`, replacing any file there, and writes `header`, the encoded
    /// `Invocation`, as its first frame.
    pub fn create(path: &Path, header: &[u8], max_bytes: u64) -> io::Result<(Self, SpoolSource)> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let mut file = File::create(path)?;
        let framed = frame(header);
        file.write_all(&framed)?;
        let header_end = framed.len() as u64;
        let shared = Arc::new(Shared::default());
        shared.published.store(header_end, Ordering::Release);
        shared.spooled_bytes.store(header_end, Ordering::Relaxed);
        Ok((
            Self {
                file: Some(file),
                path: path.to_owned(),
                written: header_end,
                max_bytes,
                pending_gap: SpoolGap::default(),
                total_gap: SpoolGap::default(),
                shared: shared.clone(),
                error: None,
            },
            SpoolSource {
                path: path.to_owned(),
                header_end,
                shared,
            },
        ))
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Appends one message, or counts it as left out when the spool is full and the message may
    /// be left out, or when the file cannot be written. Never waits on anything but the disk.
    /// Returns whether it was written.
    pub fn append(&mut self, message: &[u8], keep_past_cap: bool) -> bool {
        let framed = frame(message);
        let len = framed.len() as u64;
        let fits = self.written.saturating_add(len) <= self.max_bytes;
        if !(fits || keep_past_cap) || !self.write_frame(&framed) {
            self.pending_gap.messages += 1;
            self.pending_gap.bytes += len;
            self.total_gap.messages += 1;
            self.total_gap.bytes += len;
            *self.shared.not_spooled.lock().unwrap() = self.total_gap;
            return false;
        }
        true
    }

    fn write_frame(&mut self, framed: &[u8]) -> bool {
        let Some(file) = self.file.as_mut() else {
            return false;
        };
        let start = self.written;
        if let Err(e) = file.write_all(framed) {
            // A frame written in part would end the file for every reader; cut it off, and stop
            // writing if even that fails.
            let cut = file
                .set_len(start)
                .and_then(|()| file.seek(SeekFrom::Start(start)).map(drop));
            self.error = Some(match cut {
                Ok(()) => format!("writing the spool {}: {e}", self.path.display()),
                Err(cut) => {
                    self.file = None;
                    format!(
                        "writing the spool {}: {e}; it is not written again, because cutting the frame off failed: {cut}",
                        self.path.display()
                    )
                }
            });
            return false;
        }
        if !self.pending_gap.is_empty() {
            self.shared
                .gaps
                .lock()
                .unwrap()
                .push((start, self.total_gap));
            self.pending_gap = SpoolGap::default();
        }
        self.written = start + framed.len() as u64;
        self.shared
            .spooled_bytes
            .store(self.written, Ordering::Relaxed);
        self.shared.spooled_messages.fetch_add(1, Ordering::Relaxed);
        self.shared.published.store(self.written, Ordering::Release);
        self.shared.notify.notify_waiters();
        true
    }

    /// The last error writing the file, if any.
    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    /// Ends the spool: readers read to its end and then see [`SpoolItem::End`].
    pub fn close(mut self) {
        if let Some(file) = self.file.take() {
            drop(file.sync_data());
        }
        if !self.pending_gap.is_empty() {
            self.shared
                .gaps
                .lock()
                .unwrap()
                .push((self.written, self.total_gap));
        }
        self.shared.closed.store(true, Ordering::Release);
        self.shared.notify.notify_waiters();
    }
}

impl Drop for SpoolWriter {
    /// A writer dropped without `close`, as when the helper's reader panics, still ends the
    /// readers' passes rather than leaving them waiting.
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::Release);
        self.shared.notify.notify_waiters();
    }
}

impl SpoolSource {
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// A pass from the first message after the header.
    pub fn reader(&self) -> io::Result<SpoolReader> {
        let mut file = File::open(&self.path)?;
        file.seek(SeekFrom::Start(self.header_end))?;
        Ok(SpoolReader {
            file,
            buf: Vec::new(),
            taken: 0,
            pos: self.header_end,
            shared: self.shared.clone(),
            next_gap: 0,
        })
    }

    pub fn is_closed(&self) -> bool {
        self.shared.closed.load(Ordering::Acquire)
    }

    /// The bytes written, the header's included, and the messages written.
    pub fn spooled(&self) -> (u64, u64) {
        (
            self.shared.spooled_bytes.load(Ordering::Relaxed),
            self.shared.spooled_messages.load(Ordering::Relaxed),
        )
    }

    /// Every message left out so far.
    pub fn not_spooled(&self) -> SpoolGap {
        *self.shared.not_spooled.lock().unwrap()
    }
}

impl SpoolReader {
    /// The offset just past the last frame this pass read.
    pub fn position(&self) -> u64 {
        self.pos
    }

    /// Whether this pass has read every frame written so far.
    pub fn at_published_end(&self) -> bool {
        self.pos >= self.shared.published.load(Ordering::Acquire)
    }

    fn gap_at(&mut self, offset: u64) -> Option<SpoolGap> {
        let gaps = self.shared.gaps.lock().unwrap();
        while let Some((at, gap)) = gaps.get(self.next_gap) {
            if *at > offset {
                return None;
            }
            self.next_gap += 1;
            if *at == offset {
                return Some(*gap);
            }
        }
        None
    }

    /// The next message, waiting for the writer when this pass has read everything written.
    pub async fn next(&mut self) -> io::Result<SpoolItem> {
        let shared = self.shared.clone();
        loop {
            let notified = shared.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            // `closed` is read before `published`: a writer publishes its last frame before it
            // closes, so a pass that sees the spool closed then sees every frame.
            let closed = self.shared.closed.load(Ordering::Acquire);
            let published = self.shared.published.load(Ordering::Acquire);
            if self.pos < published {
                let start = self.pos;
                let gap = self.gap_at(start);
                let bytes = self.read_frame(published)?;
                return Ok(SpoolItem::Message {
                    bytes,
                    end: self.pos,
                    gap,
                });
            }
            if closed {
                let gap = self.gap_at(self.pos);
                return Ok(SpoolItem::End { gap });
            }
            notified.await;
        }
    }

    /// The next `n` bytes, reading no further than `limit`.
    fn take(&mut self, n: usize, limit: u64) -> io::Result<&[u8]> {
        while self.buf.len() - self.taken < n {
            self.buf.drain(..self.taken);
            self.taken = 0;
            let file_pos = self.pos + self.buf.len() as u64;
            let want = usize::try_from(limit.saturating_sub(file_pos))
                .unwrap_or(usize::MAX)
                .min(READ_CHUNK.max(n - self.buf.len()));
            if want == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "a spool frame runs past what the writer published",
                ));
            }
            let old = self.buf.len();
            self.buf.resize(old + want, 0);
            let got = self.file.read(&mut self.buf[old..])?;
            self.buf.truncate(old + got);
            if got == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "the spool ends inside a published frame",
                ));
            }
        }
        let start = self.taken;
        self.taken += n;
        self.pos += n as u64;
        Ok(&self.buf[start..start + n])
    }

    fn read_frame(&mut self, limit: u64) -> io::Result<Vec<u8>> {
        let mut len: u64 = 0;
        let mut header_len = 0u32;
        loop {
            let byte = self.take(1, limit)?[0];
            len |= u64::from(byte & 0x7f) << (7 * header_len);
            header_len += 1;
            if byte & 0x80 == 0 {
                break;
            }
            if header_len == 10 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "a spool frame's length is not a varint",
                ));
            }
        }
        let len = usize::try_from(len).map_err(io::Error::other)?;
        Ok(self.take(len, limit)?.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn messages(n: usize) -> Vec<Vec<u8>> {
        (0..n)
            .map(|i| format!("message {i}").into_bytes())
            .collect()
    }

    async fn read_all(
        source: &SpoolSource,
    ) -> (Vec<(Vec<u8>, Option<SpoolGap>)>, Option<SpoolGap>) {
        let mut reader = source.reader().unwrap();
        let mut out = Vec::new();
        loop {
            match reader.next().await.unwrap() {
                SpoolItem::Message { bytes, gap, .. } => out.push((bytes, gap)),
                SpoolItem::End { gap } => return (out, gap),
            }
        }
    }

    #[tokio::test]
    async fn every_message_is_read_in_order_on_every_pass() {
        let dir = tempfile::tempdir().unwrap();
        let (mut writer, source) =
            SpoolWriter::create(&dir.path().join("s.pb"), b"header", u64::MAX).unwrap();
        for m in messages(1000) {
            assert!(writer.append(&m, false));
        }
        writer.close();
        for _ in 0..2 {
            let (read, end_gap) = read_all(&source).await;
            assert_eq!(
                read.into_iter().map(|(m, _)| m).collect::<Vec<_>>(),
                messages(1000)
            );
            assert_eq!(end_gap, None);
        }
    }

    #[tokio::test]
    async fn a_reader_waits_for_the_writer() {
        let dir = tempfile::tempdir().unwrap();
        let (mut writer, source) =
            SpoolWriter::create(&dir.path().join("s.pb"), b"header", u64::MAX).unwrap();
        let read = tokio::spawn({
            let source = source.clone();
            async move { read_all(&source).await }
        });
        let written = std::thread::spawn(move || {
            for m in messages(100) {
                writer.append(&m, false);
                std::thread::sleep(std::time::Duration::from_micros(200));
            }
            writer.close();
        });
        let (read, _) = tokio::time::timeout(std::time::Duration::from_secs(10), read)
            .await
            .expect("the pass ends once the writer closes")
            .unwrap();
        written.join().unwrap();
        assert_eq!(
            read.into_iter().map(|(m, _)| m).collect::<Vec<_>>(),
            messages(100)
        );
    }

    #[tokio::test]
    async fn the_cap_leaves_messages_out_and_says_where() {
        let dir = tempfile::tempdir().unwrap();
        let header = b"header";
        // The header's frame and three of the 10-byte frames below fit.
        let max = (1 + header.len() + 3 * 10) as u64;
        let (mut writer, source) =
            SpoolWriter::create(&dir.path().join("s.pb"), header, max).unwrap();
        let m = |i: u8| vec![i; 9];
        for i in 0..3 {
            assert!(writer.append(&m(i), false));
        }
        assert!(!writer.append(&m(3), false));
        assert!(!writer.append(&m(4), false));
        // A message that ends the command is written past the cap.
        assert!(writer.append(&m(5), true));
        assert!(!writer.append(&m(6), false));
        writer.close();

        let (read, end_gap) = read_all(&source).await;
        let gap2 = SpoolGap {
            messages: 2,
            bytes: 20,
        };
        assert_eq!(
            read,
            vec![(m(0), None), (m(1), None), (m(2), None), (m(5), Some(gap2)),]
        );
        assert_eq!(
            end_gap,
            Some(SpoolGap {
                messages: 3,
                bytes: 30
            })
        );
        assert_eq!(
            source.not_spooled(),
            SpoolGap {
                messages: 3,
                bytes: 30
            }
        );
    }

    #[test]
    fn the_spool_is_an_event_log_of_length_delimited_frames() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.pb");
        let (mut writer, _source) = SpoolWriter::create(&path, b"header", u64::MAX).unwrap();
        writer.append(b"one", false);
        writer.close();
        assert_eq!(std::fs::read(&path).unwrap(), b"\x06header\x03one");
    }
}
