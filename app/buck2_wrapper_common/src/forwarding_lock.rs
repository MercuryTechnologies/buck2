/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! The lock that tells `buck2 kill` whether event forwarding helpers still run.
//!
//! For each helper it starts, the daemon takes a shared `flock` lock on one file per isolation
//! directory, [`forwarding_lock_path`] of its log directory, and hands the open file to the helper.
//! A `flock` lock belongs to the open file, not to a process, so it lasts while the helper, or any
//! process the helper started with the file, still runs, whether or not the daemon does, and the
//! kernel drops it once the last of them ends. `buck2 kill` waits until it can take the lock
//! exclusively, which it can once every helper has ended.
//!
//! Lives here, rather than with the helpers, so that the client takes no dependency on the server.

#[cfg(unix)]
use std::fs::File;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

const LOCK_FILE: &str = "event-forwarding.lock";
/// `flock` cannot wait with a timeout, so the wait polls; 50 ms adds at most that to a kill.
#[cfg(unix)]
const POLL: Duration = Duration::from_millis(50);

/// The lock file of the event forwarding helpers whose daemon writes its logs to `log_dir`.
pub fn forwarding_lock_path(log_dir: &Path) -> PathBuf {
    log_dir.join(LOCK_FILE)
}

/// Opens the lock file at `path`, creating it and its directory as needed, and takes a shared lock
/// on it. The lock lasts while the returned file, or a copy that a child process inherited, is
/// open. The file is close-on-exec, as Rust opens every file, so a child process inherits it only
/// when its command clears that flag in the child.
#[cfg(unix)]
pub fn hold_shared(path: &Path) -> io::Result<File> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    flock(&file, libc::LOCK_SH)?;
    Ok(file)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Released {
    Yes,
    TimedOut,
}

/// A lock file that does not exist counts as released: no helper ever started for that log
/// directory.
pub async fn wait_until_released(path: &Path, timeout: Duration) -> io::Result<Released> {
    #[cfg(unix)]
    {
        let file = match File::open(path) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Released::Yes),
            Err(e) => return Err(e),
        };
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            // Closing `file` on return drops the exclusive lock again.
            match flock(&file, libc::LOCK_EX | libc::LOCK_NB) {
                Ok(()) => return Ok(Released::Yes),
                Err(e) if e.raw_os_error() == Some(libc::EWOULDBLOCK) => {}
                Err(e) => return Err(e),
            }
            if tokio::time::Instant::now() >= deadline {
                return Ok(Released::TimedOut);
            }
            tokio::time::sleep(POLL).await;
        }
    }
    #[cfg(not(unix))]
    {
        // The daemon takes no lock where `flock` does not exist.
        let _unused = (path, timeout);
        Ok(Released::Yes)
    }
}

#[cfg(unix)]
fn flock(file: &File, operation: libc::c_int) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    loop {
        // SAFETY: `flock` reads no memory, and the descriptor is open while `file` lives.
        if unsafe { libc::flock(file.as_raw_fd(), operation) } == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn lock_in(dir: &tempfile::TempDir) -> PathBuf {
        forwarding_lock_path(&dir.path().join("log"))
    }

    #[tokio::test]
    async fn a_missing_lock_file_is_released() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            wait_until_released(&lock_in(&dir), Duration::ZERO)
                .await
                .unwrap(),
            Released::Yes
        );
    }

    #[tokio::test]
    async fn a_held_lock_times_out_and_a_dropped_one_is_released() {
        let dir = tempfile::tempdir().unwrap();
        let path = lock_in(&dir);
        // `flock` locks of separate opens conflict within one process too.
        let held = hold_shared(&path).unwrap();
        assert_eq!(
            wait_until_released(&path, Duration::from_millis(120))
                .await
                .unwrap(),
            Released::TimedOut
        );
        drop(held);
        assert_eq!(
            wait_until_released(&path, Duration::ZERO).await.unwrap(),
            Released::Yes
        );
    }

    #[tokio::test]
    async fn the_wait_ends_when_the_holder_lets_go() {
        let dir = tempfile::tempdir().unwrap();
        let path = lock_in(&dir);
        let held = hold_shared(&path).unwrap();
        let release = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            drop(held);
        });
        assert_eq!(
            wait_until_released(&path, Duration::from_secs(60))
                .await
                .unwrap(),
            Released::Yes
        );
        release.await.unwrap();
    }

    #[test]
    fn shared_holders_do_not_block_each_other() {
        let dir = tempfile::tempdir().unwrap();
        let path = lock_in(&dir);
        let _one = hold_shared(&path).unwrap();
        let _two = hold_shared(&path).unwrap();
    }
}
