/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

use std::ops::Add as _;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::sync::LazyLock;
use std::time::Duration;
use std::time::Instant;

use async_recursion::async_recursion;
use buck2_common::file_ops::metadata::FileDigest;
use buck2_common::file_ops::metadata::FileDigestConfig;
use buck2_common::file_ops::metadata::FileMetadata;
use buck2_common::file_ops::metadata::FileType;
use buck2_common::file_ops::metadata::TrackedFileDigest;
use buck2_directory::directory::entry::DirectoryEntry;
use buck2_error::BuckErrorContext;
use buck2_error::BuckErrorOptionContext;
use buck2_fs::async_fs_util::spawn_blocking;
use buck2_fs::error::IoResultExt;
use buck2_fs::fs_util;
use buck2_fs::paths::RelativePath;
use buck2_fs::paths::abs_norm_path::AbsNormPath;
use buck2_fs::paths::abs_norm_path::AbsNormPathBuf;
use buck2_fs::paths::file_name::FileNameBuf;
use buck2_util::future::try_join_all;
use derive_more::Add;
use faccess::PathExt;
use futures::Future;
use futures::future::try_join;
use pathdiff::diff_paths;
use tokio::sync::Semaphore;

use crate::directory::ActionDirectoryBuilder;
use crate::directory::ActionDirectoryEntry;
use crate::directory::ActionDirectoryMember;
use crate::directory::new_symlink;
use crate::execute::blocking::BlockingExecutor;

#[derive(Add, Default)]
pub struct HashingInfo {
    pub hashing_duration: Duration,
    pub hashed_artifacts_count: u64,
}

impl HashingInfo {
    fn new(hashing_duration: Duration, hashed_artifacts_count: u64) -> HashingInfo {
        HashingInfo {
            hashing_duration,
            hashed_artifacts_count,
        }
    }
}

// When cleaning up artifacts in buck-out, std::fs::remove_dir_all() (and
// non-sudo `rm -rf`) is not able to list/remove files from directories without
// the read/write/execute bits being set. Since buck and RE make no promises
// about preserving anything other than the execution bit, we normalize the
// **directory** permissions here on the outputs of local actions to allow for
// removal later by operations like "prepare output directory" or "clean" or
// "clean stale".
//
// We also normalize file permissions, so that local action outputs have the
// same permissions they would as if the action had run remotely, and we'd
// downloaded the result from CAS. Note that `std::fs:remove*` _can_ remove
// non-writable files. It's the directories that matter for the cleanup operations.
fn do_normalize_permissions(path: &AbsNormPathBuf) -> buck2_error::Result<()> {
    // While the path ould have been populated by an action, we only get here if
    // we've walked the output tree and know the path exists already. Hence we
    // categorize this as internal, not user.
    let m = fs_util::symlink_metadata(path).categorize_internal()?;
    let mut perms = m.permissions();
    #[cfg(unix)]
    {
        let mode = perms.mode()
            | if m.is_dir() {
                0o755
            } else if 0 != (perms.mode() & 0o111) {
                0o444
            } else {
                0o644
            };
        if mode != perms.mode() {
            perms.set_mode(mode);
            use std::os::unix::fs::MetadataExt;
            if m.is_file() && m.nlink() > 1 {
                // A local action that hard-linked one of its inputs into its output shares that
                // input's inode, which under `cas_shared_cache_copy_policy = hardlink` is the
                // read-only blob in the shared CAS directory. Chmod-ing it would make the store
                // and every checkout's copy writable, so give this path its own inode first.
                break_hard_link(path, perms)?;
            } else {
                fs_util::set_permissions(path, perms).categorize_input()?;
            }
        }
    }
    #[cfg(not(unix))]
    {
        if perms.readonly() {
            #[allow(clippy::permissions_set_readonly_false)]
            perms.set_readonly(false);
            fs_util::set_permissions(path, perms).categorize_internal()?;
        }
    }
    Ok(())
}

/// Gives every regular file at or under `path` its own inode and the owner-write bit, so a tool
/// that writes into it in place changes this copy and nothing else. Missing paths are fine.
///
/// An incremental action (`no_outputs_cleanup`) runs its tool over the previous run's outputs
/// in place. Under `cas_shared_cache_copy_policy = hardlink` those outputs are links to the
/// read-only blobs of the shared CAS directory, and read-only does not stop the owner from
/// `chmod u+w $OUT && echo >> $OUT`: buck2 is that owner, since buck2-casd runs as the build
/// user. A copy made with `fs::copy` keeps the blob's 0444 instead, which the tool then cannot
/// write; the write bit fixes that too.
#[cfg(unix)]
pub fn make_owner_writable(path: &AbsNormPath) -> buck2_error::Result<()> {
    use std::os::unix::fs::MetadataExt;

    let Some(m) = fs_util::symlink_metadata_if_exists(path)? else {
        return Ok(());
    };
    if m.is_dir() {
        for entry in fs_util::read_dir(path).categorize_internal()? {
            make_owner_writable(&entry?.path())?;
        }
    } else if m.is_file() {
        let mut perms = m.permissions();
        let mode = perms.mode() | 0o200;
        if m.nlink() > 1 {
            perms.set_mode(mode);
            break_hard_link(path, perms)?;
        } else if mode != perms.mode() {
            perms.set_mode(mode);
            fs_util::set_permissions(path, perms).categorize_internal()?;
        }
    }
    Ok(())
}

#[cfg(not(unix))]
pub fn make_owner_writable(_path: &AbsNormPath) -> buck2_error::Result<()> {
    Ok(())
}

/// Replaces `path` with a copy carrying `perms`, through a sibling temporary name, so the other
/// names of the old inode keep their content and mode.
#[cfg(unix)]
fn break_hard_link(path: &AbsNormPath, perms: std::fs::Permissions) -> buck2_error::Result<()> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(format!(".buck2-unlink-{}", std::process::id()));
    let tmp = std::path::PathBuf::from(tmp);
    let result = (|| {
        std::fs::copy(path, &tmp)?;
        std::fs::set_permissions(&tmp, perms)?;
        std::fs::rename(&tmp, path)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result.map_err(|e| {
        buck2_error::buck2_error!(
            buck2_error::ErrorTag::Input,
            "Error giving `{}` its own copy before changing its mode: {}",
            path,
            e
        )
    })
}

pub async fn build_entry_from_disk(
    path: AbsNormPathBuf,
    digest_config: FileDigestConfig,
    blocking_executor: &dyn BlockingExecutor,
    project_root: &AbsNormPath,
) -> buck2_error::Result<(
    Option<ActionDirectoryEntry<ActionDirectoryBuilder>>,
    HashingInfo,
)> {
    // Get file metadata. If the file is missing, ignore it.
    //
    // If the symlink points to an input or output of this action, the artifact
    // value associated with the symlink will include its target, and something
    // can just consume the symlink artifact. If the symlink targets something
    // that isn't in the inputs or outputs, the artifactvalue won't have it
    // either, and consumers will need to explicitly have the artifact both for
    // the symlink and its target. Note that this function only processes the
    // symlink itself, not the target/destination. If the target is also an
    // output artifact for this action, another call to `build_entry_from_disk`
    // may process it.
    let m = match std::fs::symlink_metadata(&path) {
        Ok(m) => m,
        // A NotFound error here means that the action failed to produce one of
        // its expected outputs. While this output is missing, others may not
        // be. We intensionally ignore this error so that we can process the
        // other outputs and normalize their permissions (so the files can be
        // removed later by the materializer). Ignoring failures here and
        // catching them later also allows the action executor to report stats
        // on the action execution prior to turnl If we returned an error here
        // we'd cut that process short.  The BuckActionExecutor has a check for
        // missing outputs. When `None` is returned here the output isn't listed
        // in the digested results, and that check will produce a missing
        // outputs error.
        //
        // Additionally, it's possible the output doesn't exist because the
        // action failed due to corrupted materialized state (eg a user
        // deleted/changed a file in buck-out). The "check all inputs match the
        // materializer state" check is expensive. We don't perform it before
        // running every action, it's only run if the action returns an
        // exit_code != 0. If we returned an error for missing files here, we'd
        // skip those checks, and not know that the materialized state was
        // incorrect.
        Err(ref err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok((None, HashingInfo::default()));
        }
        Err(err) => return Err(err.into()),
    };
    let mut hashing_info = HashingInfo::default();
    let value = match FileType::from(m.file_type()) {
        FileType::File => {
            let (file_metadata, file_hashing_info): (FileMetadata, HashingInfo) =
                build_file_metadata(path, digest_config).await?;
            hashing_info = hashing_info.add(file_hashing_info);
            DirectoryEntry::Leaf(ActionDirectoryMember::File(file_metadata))
        }
        FileType::Symlink => DirectoryEntry::Leaf(create_symlink(&path, project_root)?),
        FileType::Directory => {
            let (dir, dir_hashing_info) =
                build_dir_from_disk(path, digest_config, blocking_executor, project_root).await?;
            hashing_info = hashing_info.add(dir_hashing_info);
            DirectoryEntry::Dir(dir)
        }
        FileType::Unknown => {
            return Err(buck2_error::buck2_error!(
                buck2_error::ErrorTag::Input,
                "Path {:?} is of an unknown file type.",
                path
            ));
        }
    };

    Ok((Some(value), hashing_info))
}

#[async_recursion]
async fn build_dir_from_disk(
    disk_path: AbsNormPathBuf,
    digest_config: FileDigestConfig,
    blocking_executor: &dyn BlockingExecutor,
    project_root: &AbsNormPath,
) -> buck2_error::Result<(ActionDirectoryBuilder, HashingInfo)> {
    // A disk scan is a complete listing of what's there, so the tree this builds is uniformly
    // exhaustive (each level is built from its own builder, bottom-up).
    let mut builder = ActionDirectoryBuilder::empty_exhaustive();
    let mut hashing_info = HashingInfo::default();

    let mut directory_names: Vec<FileNameBuf> = Vec::new();
    let mut directory_futures: Vec<_> = Vec::new();
    let mut file_names: Vec<FileNameBuf> = Vec::new();
    let mut file_futures: Vec<_> = Vec::new();

    let files = blocking_executor
        .execute_io_inline(|| {
            do_normalize_permissions(&disk_path)?;
            fs_util::read_dir(&disk_path)
                .categorize_internal()
                .map_err(Into::into)
        })
        .await?;
    for file in files {
        let file = file?;
        let filetype = file.file_type()?;
        let filename = file.file_name();

        let filename = filename
            .to_str()
            .internal_error("Filename is not UTF-8")
            .and_then(|f| FileNameBuf::try_from(f.to_owned()))
            .with_buck_error_context(|| {
                format!("Invalid filename: {}", disk_path.clone().display())
            })?;

        let mut child_disk_path = disk_path.clone();
        child_disk_path.push(&filename);

        match FileType::from(filetype) {
            FileType::File => {
                let file_future = build_file_metadata(child_disk_path, digest_config);
                file_names.push(filename);
                file_futures.push(file_future)
            }
            FileType::Symlink => {
                builder.insert(
                    filename,
                    DirectoryEntry::Leaf(create_symlink(&child_disk_path, project_root)?),
                )?;
            }
            FileType::Directory => {
                let dir_future = build_dir_from_disk(
                    child_disk_path,
                    digest_config,
                    blocking_executor,
                    project_root,
                );
                directory_names.push(filename);
                directory_futures.push(dir_future);
            }
            FileType::Unknown => (),
        };
    }

    let (file_results, dir_results) =
        try_join(try_join_all(file_futures), try_join_all(directory_futures)).await?;

    for (filename, file_res) in file_names.into_iter().zip(file_results.into_iter()) {
        let (file_metadata, file_hashing_info) = file_res;
        hashing_info = hashing_info.add(file_hashing_info);
        builder.insert(
            filename,
            DirectoryEntry::Leaf(ActionDirectoryMember::File(file_metadata)),
        )?;
    }

    for (filename, dir_res) in directory_names.into_iter().zip(dir_results.into_iter()) {
        let (dir_builder, dir_hashing_info) = dir_res;
        hashing_info = hashing_info.add(dir_hashing_info);
        builder.insert(filename, DirectoryEntry::Dir(dir_builder))?;
    }

    Ok((builder, hashing_info))
}

fn build_file_metadata(
    disk_path: AbsNormPathBuf,
    digest_config: FileDigestConfig,
) -> impl Future<Output = buck2_error::Result<(FileMetadata, HashingInfo)>> {
    static SEMAPHORE: LazyLock<Semaphore> = LazyLock::new(|| Semaphore::new(100));
    let io_task = move || {
        do_normalize_permissions(&disk_path)?;
        let hashing_start = Instant::now();
        let digest = FileDigest::from_file(&disk_path, digest_config);
        let hashing_info = HashingInfo::new(Instant::now() - hashing_start, 1);

        buck2_error::Ok((disk_path.executable(), hashing_info, digest))
    };

    async move {
        let _permit = SEMAPHORE.acquire().await.unwrap();
        let io_task = spawn_blocking(io_task);
        let (is_executable, hashing_info, file_digest) = io_task.await??;
        let file_digest = file_digest?;
        let file_metadata = FileMetadata {
            digest: TrackedFileDigest::new(file_digest, digest_config.as_cas_digest_config()),
            is_executable,
        };

        Ok((file_metadata, hashing_info))
    }
}

fn create_symlink(
    path: &AbsNormPathBuf,
    project_root: &AbsNormPath,
) -> buck2_error::Result<ActionDirectoryMember> {
    let mut symlink_target = fs_util::read_link(path).categorize_internal()?;
    if cfg!(windows) && symlink_target.is_relative() {
        let directory_path = path
            .parent()
            .with_internal_error(|| format!("failed to get parent of {}", path.display()))?;
        let canonical_path = fs_util::canonicalize(directory_path)
            .categorize_internal()
            .buck_error_context(format!(
                "failed to get canonical path of {}",
                directory_path.display()
            ))?;
        if !canonical_path.starts_with(project_root) {
            let normalized_target = symlink_target
                .to_str()
                .internal_error("can't convert path to str")?
                .replace('\\', "/");
            let target_abspath =
                canonical_path.join_normalized(RelativePath::unchecked_new(&normalized_target))?;
            // Recalculate symlink target if it points from symlinked buck-out to the files inside project root.
            if target_abspath.starts_with(project_root) {
                symlink_target = diff_paths(target_abspath, directory_path)
                    .internal_error("can't calculate relative path")?;
            }
        }
    }
    new_symlink(symlink_target)
}

#[cfg(all(test, unix))]
mod tests {
    use std::io::Write;
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::fs::PermissionsExt;

    use buck2_fs::paths::abs_norm_path::AbsNormPathBuf;

    use super::do_normalize_permissions;

    #[test]
    fn normalizing_a_hard_linked_output_leaves_the_other_name_alone() {
        let dir = tempfile::tempdir().unwrap();
        let blob = dir.path().join("blob");
        std::fs::write(&blob, b"same bytes").unwrap();
        std::fs::set_permissions(&blob, std::fs::Permissions::from_mode(0o444)).unwrap();
        let out = dir.path().join("out");
        std::fs::hard_link(&blob, &out).unwrap();

        do_normalize_permissions(&AbsNormPathBuf::new(out.clone()).unwrap()).unwrap();

        let b = std::fs::metadata(&blob).unwrap();
        let o = std::fs::metadata(&out).unwrap();
        assert_eq!((b.mode() & 0o777, b.nlink()), (0o444, 1));
        assert_eq!(o.mode() & 0o777, 0o644);
        assert_ne!(b.ino(), o.ino());
        assert_eq!(std::fs::read(&out).unwrap(), b"same bytes");
    }

    #[test]
    fn owner_writable_breaks_links_and_adds_the_write_bit_under_a_tree() {
        use std::os::unix::fs::MetadataExt;

        let dir = tempfile::tempdir().unwrap();
        let blob = dir.path().join("blob");
        std::fs::write(&blob, b"blob bytes").unwrap();
        std::fs::set_permissions(&blob, std::fs::Permissions::from_mode(0o444)).unwrap();
        let out = dir.path().join("out");
        std::fs::create_dir_all(out.join("sub")).unwrap();
        std::fs::hard_link(&blob, out.join("sub/linked")).unwrap();
        std::fs::write(out.join("copied"), b"copied").unwrap();
        std::fs::set_permissions(out.join("copied"), std::fs::Permissions::from_mode(0o555))
            .unwrap();
        std::os::unix::fs::symlink("copied", out.join("sym")).unwrap();

        super::make_owner_writable(&AbsNormPathBuf::new(out.clone()).unwrap()).unwrap();
        super::make_owner_writable(&AbsNormPathBuf::new(dir.path().join("missing")).unwrap())
            .unwrap();

        let b = std::fs::metadata(&blob).unwrap();
        assert_eq!((b.mode() & 0o777, b.nlink()), (0o444, 1));
        assert_eq!(std::fs::read(&blob).unwrap(), b"blob bytes");
        let l = std::fs::metadata(out.join("sub/linked")).unwrap();
        assert_eq!((l.mode() & 0o777, l.nlink()), (0o644, 1));
        assert_ne!(l.ino(), b.ino());
        assert_eq!(
            std::fs::read(out.join("sub/linked")).unwrap(),
            b"blob bytes"
        );
        let c = std::fs::metadata(out.join("copied")).unwrap();
        assert_eq!(c.mode() & 0o777, 0o755);
        assert!(
            std::fs::symlink_metadata(out.join("sym"))
                .unwrap()
                .is_symlink()
        );
        // What the incremental tool does next lands on the copy only.
        std::fs::OpenOptions::new()
            .append(true)
            .open(out.join("sub/linked"))
            .unwrap()
            .write_all(b" more")
            .unwrap();
        assert_eq!(std::fs::read(&blob).unwrap(), b"blob bytes");
    }

    #[test]
    fn normalizing_a_single_name_file_keeps_its_inode() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        std::fs::write(&out, b"x").unwrap();
        std::fs::set_permissions(&out, std::fs::Permissions::from_mode(0o444)).unwrap();
        let ino = std::fs::metadata(&out).unwrap().ino();

        do_normalize_permissions(&AbsNormPathBuf::new(out.clone()).unwrap()).unwrap();

        let o = std::fs::metadata(&out).unwrap();
        assert_eq!((o.ino(), o.mode() & 0o777), (ino, 0o644));
    }
}
