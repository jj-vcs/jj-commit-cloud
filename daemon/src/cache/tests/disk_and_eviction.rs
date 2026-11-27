// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use super::super::eviction::EvictionStats;
#[cfg(unix)]
use super::super::eviction::is_pid_dead;
use super::super::l2::{create_dir_all_private, create_private_file_with_initial_mode};
use super::super::{
    CACHE_STREAM_CHUNK_BYTES, CacheScope, CacheStatsSnapshot, DEFAULT_MAX_L2_OBJECT_BYTES,
    MAX_L1_OBJECT_BYTES, ObjectKind, TwoTierCache, effective_max_l2_object_bytes,
};
use super::{collect_range_chunks, git_blob_id, tree_payload};
use bytes::Bytes;
use cc_common::backend::Commit;
use cc_common::op_store::{Operation, View};
use prost::Message;
use sha1::{Digest, Sha1};
use tokio::sync::{Notify, watch};

#[cfg(unix)]
#[test]
fn cache_directories_and_files_enforce_private_permissions() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let cache_root = dir.path().join("cache");
    fs::create_dir_all(&cache_root).unwrap();
    fs::set_permissions(&cache_root, fs::Permissions::from_mode(0o755)).unwrap();

    let cache = TwoTierCache::new(cache_root.clone(), 1024 * 1024).unwrap();
    let scope = CacheScope::new("http://127.0.0.1:8080", "repo-alpha");
    let content = Bytes::from_static(b"secret payload");
    let id = git_blob_id(&content);
    cache.put_write_through(&scope, ObjectKind::File, &id, content);

    let object_path = cache.object_path(&scope, ObjectKind::File, &id).unwrap();
    let marker_path = cache
        .inner
        .scoped_path(&scope, ObjectKind::File, &id)
        .unwrap();

    for dir_path in [
        cache_root.as_path(),
        cache_root.join("objects").as_path(),
        cache_root.join("scopes").as_path(),
        cache_root.join("staging").as_path(),
        cache_root
            .join("scopes")
            .join(scope.namespace_hex())
            .as_path(),
        object_path.parent().unwrap(),
        marker_path.parent().unwrap(),
    ] {
        let mode = fs::metadata(dir_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            mode,
            0o700,
            "expected 0700 on {}, got {mode:o}",
            dir_path.display()
        );
    }

    for file_path in [object_path.as_path(), marker_path.as_path()] {
        let mode = fs::metadata(file_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            mode,
            0o600,
            "expected 0600 on {}, got {mode:o}",
            file_path.display()
        );
    }
}

#[tokio::test]
async fn lookup_cached_skips_large_l2_file_blobs_without_loading_into_ram() {
    let dir = tempfile::tempdir().unwrap();
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 8 * 1024 * 1024).unwrap();
    let scope = CacheScope::new("http://127.0.0.1:8080", "repo-alpha");

    // Valid >4 MiB File blob stored in L2 via BlobSpooler must not be loaded by `lookup_cached`,
    // must remain intact on disk, and must stream via `read_cached_file_range`.
    let payload: Vec<u8> = (0..(MAX_L1_OBJECT_BYTES + 16 * 1024))
        .map(|i| (i % 251) as u8)
        .collect();
    let large_id = git_blob_id(&payload);
    let mut spooler = cache.new_write_blob_spooler(Some(payload.len() as u64));
    for chunk in payload.chunks(CACHE_STREAM_CHUNK_BYTES) {
        spooler.write_chunk(chunk).await;
    }
    assert!(spooler.commit(scope.clone(), large_id.clone(), true).await);
    assert_eq!(cache.stats().l1_entries, 0);
    let l2_path = cache
        .object_path(&scope, ObjectKind::File, &large_id)
        .unwrap();
    assert!(l2_path.exists());

    assert_eq!(
        cache.lookup_cached(&scope, ObjectKind::File, &large_id),
        None,
        "lookup_cached must never load > MAX_L1_OBJECT_BYTES File blobs into RAM"
    );
    assert_eq!(cache.stats().l2_hits, 0);
    assert_eq!(cache.stats().l1_entries, 0);
    assert!(
        l2_path.exists(),
        "lookup_cached must not delete valid large L2 File blobs"
    );

    let rx = cache
        .read_cached_file_range(&scope, &large_id, MAX_L1_OBJECT_BYTES as u64, 4096)
        .await
        .unwrap()
        .expect("large blob must still stream from L2");
    let joined: Vec<u8> = collect_range_chunks(rx)
        .await
        .unwrap()
        .into_iter()
        .flatten()
        .collect();
    assert_eq!(
        joined,
        &payload[MAX_L1_OBJECT_BYTES..MAX_L1_OBJECT_BYTES + 4096]
    );
    assert_eq!(cache.stats().l2_hits, 1);

    // Even a huge sparse file (256 MiB) at an authorized L2 File path is skipped by metadata
    // length check before any read/allocation occurs.
    let huge_id = vec![0xef; 20];
    let huge_path = cache
        .object_path(&scope, ObjectKind::File, &huge_id)
        .unwrap();
    fs::create_dir_all(huge_path.parent().unwrap()).unwrap();
    let sparse = fs::File::create(&huge_path).unwrap();
    sparse.set_len(256 * 1024 * 1024).unwrap();
    drop(sparse);
    cache.authorize_scope(&scope, ObjectKind::File, &huge_id);
    assert_eq!(
        cache.lookup_cached(&scope, ObjectKind::File, &huge_id),
        None
    );
    assert!(huge_path.exists());
}

#[tokio::test]
async fn read_cached_file_range_detects_short_eof_on_large_l2_and_corrupt_small_l2() {
    let dir = tempfile::tempdir().unwrap();
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 1024 * 1024).unwrap();
    let scope = CacheScope::new("http://127.0.0.1:8080", "repo-alpha");

    // Large L2 blob truncated mid-stream while bounded channel is backpressured.
    let large: Vec<u8> = (0..(MAX_L1_OBJECT_BYTES + 2 * 1024 * 1024))
        .map(|i| (i % 251) as u8)
        .collect();
    let large_id = git_blob_id(&large);
    assert!(
        cache
            .put_write_through_async(
                scope.clone(),
                ObjectKind::File,
                large_id.clone(),
                Bytes::from(large.clone()),
            )
            .await
    );
    let large_path = cache
        .object_path(&scope, ObjectKind::File, &large_id)
        .unwrap();
    let rx = cache
        .read_cached_file_range(&scope, &large_id, 0, 0)
        .await
        .unwrap()
        .expect("large blob cached");
    // Truncate the underlying L2 file so reading beyond the first buffered chunks hits EOF.
    let truncated_len = (CACHE_STREAM_CHUNK_BYTES * 2) as u64;
    fs::OpenOptions::new()
        .write(true)
        .open(&large_path)
        .unwrap()
        .set_len(truncated_len)
        .unwrap();
    let err = collect_range_chunks(rx).await.unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
    assert!(
        !large_path.exists(),
        "truncated L2 blob must be discarded after UnexpectedEof"
    );

    // Tampered small L2 blob is rejected and discarded rather than promoted to L1.
    let small = Bytes::from_static(b"authentic small payload");
    let small_id = git_blob_id(&small);
    cache.put_write_through(&scope, ObjectKind::File, &small_id, small.clone());
    let small_path = cache
        .object_path(&scope, ObjectKind::File, &small_id)
        .unwrap();
    fs::write(&small_path, b"authentic small payload + extra bytes").unwrap();
    let restarted = TwoTierCache::new(dir.path().to_path_buf(), 1024 * 1024).unwrap();
    assert!(
        restarted
            .read_cached_file_range(&scope, &small_id, 0, 0)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        !small_path.exists(),
        "tampered small L2 entry must be discarded"
    );
}

#[tokio::test]
async fn async_batched_helpers_and_hit_ratio_saturation() {
    let dir = tempfile::tempdir().unwrap();
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 1024 * 1024).unwrap();
    let scope_a = CacheScope::new("http://127.0.0.1:8080", "proj-a");
    let scope_b = CacheScope::new("http://127.0.0.1:8080", "proj-b");

    let b1 = Bytes::from_static(b"first blob");
    let id1 = git_blob_id(&b1);
    let b2 = Bytes::from_static(b"second blob longer");
    let id2 = git_blob_id(&b2);
    let missing_id = git_blob_id(b"not cached");

    assert!(
        cache
            .put_write_through_async(scope_a.clone(), ObjectKind::File, id1.clone(), b1.clone())
            .await
    );
    assert!(
        cache
            .put_write_through_async(scope_a.clone(), ObjectKind::File, id2.clone(), b2.clone())
            .await
    );

    assert_eq!(
        cache.blob_sizes_async(scope_a.clone(), Vec::new()).await,
        vec![]
    );
    assert_eq!(
        cache
            .blob_sizes_async(
                scope_a.clone(),
                vec![id1.clone(), missing_id.clone(), id2.clone()]
            )
            .await,
        vec![Some(b1.len() as u64), None, Some(b2.len() as u64)]
    );
    assert_eq!(
        cache
            .blob_sizes_async(scope_b.clone(), vec![id1.clone(), id2.clone()])
            .await,
        vec![None, None]
    );

    cache.authorize_scope(&scope_b, ObjectKind::File, &id1);
    cache.authorize_scope(&scope_b, ObjectKind::File, &id2);
    assert_eq!(
        cache
            .blob_sizes_async(scope_b.clone(), vec![id1.clone(), id2.clone()])
            .await,
        vec![Some(b1.len() as u64), Some(b2.len() as u64)]
    );

    let saturated = CacheStatsSnapshot {
        l1_hits: u64::MAX,
        l2_hits: u64::MAX,
        misses: u64::MAX,
        ..Default::default()
    };
    let ratio = saturated.hit_ratio();
    assert!(ratio.is_finite() && (0.0..=1.0).contains(&ratio));
}

#[cfg(unix)]
#[test]
fn startup_sweeps_dead_pid_staging_files_and_preserves_live_ones() {
    use std::process::{Command, Stdio};

    let dir = tempfile::tempdir().unwrap();
    let staging = dir.path().join("staging");
    create_dir_all_private(&staging).unwrap();

    let mut child = Command::new(std::env::current_exe().unwrap())
        .arg("--help")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn short-lived helper process");
    let dead_pid = child.id();
    let _ = child.wait().expect("reap helper process");
    assert!(is_pid_dead(dead_pid), "reaped child PID must report dead");

    let current_pid = std::process::id();
    let dead_file = staging.join(format!(".tmp.{dead_pid}.1"));
    let live_file = staging.join(format!(".tmp.{current_pid}.2"));
    let unrelated_file = staging.join("keep-me.tmp");
    let bad_name = staging.join(".tmp.notapid.3");
    for path in [&dead_file, &live_file, &unrelated_file, &bad_name] {
        fs::write(path, b"partial").unwrap();
    }

    let _cache = TwoTierCache::new(dir.path().to_path_buf(), 1024 * 1024).unwrap();
    assert!(!dead_file.exists(), "dead-PID staging file must be swept");
    assert!(live_file.exists(), "live-PID staging file must be kept");
    assert!(unrelated_file.exists(), "unrelated file must be kept");
    assert!(bad_name.exists(), "malformed temp filename must be kept");
}

#[test]
fn insert_verified_respects_max_l2_object_bytes() {
    let scope = CacheScope::new("http://127.0.0.1:8080", "repo-alpha");

    // L1 disabled, L2 capped at 16 bytes.
    let dir1 = tempfile::tempdir().unwrap();
    let capped = TwoTierCache::new_with_l2_object_cap(dir1.path().to_path_buf(), 0, 16).unwrap();
    let too_large = Bytes::from(vec![b'x'; 32]);
    let too_large_id = git_blob_id(&too_large);
    capped.put_write_through(&scope, ObjectKind::File, &too_large_id, too_large);
    assert!(
        !capped
            .object_path(&scope, ObjectKind::File, &too_large_id)
            .unwrap()
            .exists()
    );
    assert!(!capped.is_authorized(&scope, ObjectKind::File, &too_large_id));
    assert_eq!(capped.stats().write_through_objects, 0);

    let fits = Bytes::from_static(b"small-blob");
    let fits_id = git_blob_id(&fits);
    capped.put_write_through(&scope, ObjectKind::File, &fits_id, fits);
    assert!(
        capped
            .object_path(&scope, ObjectKind::File, &fits_id)
            .unwrap()
            .exists()
    );
    assert_eq!(capped.stats().write_through_objects, 1);

    // L2 disabled (`max_l2_object_bytes == 0`), L1 enabled: caches in L1 without writing L2
    // objects or scope-marker files on disk.
    let dir2 = tempfile::tempdir().unwrap();
    let l1_only =
        TwoTierCache::new_with_l2_object_cap(dir2.path().to_path_buf(), 1024 * 1024, 0).unwrap();
    let small = Bytes::from_static(b"l1-only");
    let small_id = git_blob_id(&small);
    l1_only.put_write_through(&scope, ObjectKind::File, &small_id, small.clone());
    assert!(
        !l1_only
            .object_path(&scope, ObjectKind::File, &small_id)
            .unwrap()
            .exists()
    );
    assert!(
        !l1_only
            .inner
            .scoped_path(&scope, ObjectKind::File, &small_id)
            .unwrap()
            .exists(),
        "max_l2_object_bytes == 0 must not write 0-byte scope-marker files to disk"
    );
    assert_eq!(
        fs::read_dir(dir2.path().join("scopes")).unwrap().count(),
        0,
        "scopes directory must remain empty when max_l2_object_bytes == 0"
    );
    assert_eq!(
        l1_only.lookup_cached(&scope, ObjectKind::File, &small_id),
        Some(small)
    );
}
#[cfg(unix)]
#[test]
fn l2_dir_helpers_reject_symlinks_without_modifying_target_permissions() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let dir = tempfile::tempdir().unwrap();
    let victim = dir.path().join("victim");
    fs::create_dir(&victim).unwrap();
    fs::set_permissions(&victim, fs::Permissions::from_mode(0o755)).unwrap();

    // Symlink at `cache_dir` itself must be rejected without modifying the target's mode.
    let cache_link = dir.path().join("cache_link");
    symlink(&victim, &cache_link).unwrap();
    let err = TwoTierCache::new(cache_link, 1024 * 1024)
        .err()
        .expect("symlinked cache_dir must fail");
    assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
    assert_eq!(
        fs::metadata(&victim).unwrap().permissions().mode() & 0o777,
        0o755,
        "symlinked cache_dir must not chmod target directory"
    );

    // Symlink planted inside `<cache_dir>/objects` must be rejected before creating subdirs
    // or changing the target's permissions.
    let cache_root = dir.path().join("real_cache");
    let cache = TwoTierCache::new(cache_root.clone(), 0).unwrap();
    fs::remove_dir(cache_root.join("objects")).unwrap();
    symlink(&victim, cache_root.join("objects")).unwrap();

    let scope = CacheScope::new("http://127.0.0.1:8080", "repo-alpha");
    let payload = Bytes::from_static(b"symlink-safety-payload");
    let file_id = git_blob_id(&payload);
    cache.put_write_through(&scope, ObjectKind::File, &file_id, payload);

    assert_eq!(cache.stats().l2_write_errors, 1);
    assert_eq!(
        fs::metadata(&victim).unwrap().permissions().mode() & 0o777,
        0o755,
        "symlink inside L2 cache dir must not chmod target directory"
    );
    assert_eq!(
        fs::read_dir(&victim).unwrap().count(),
        0,
        "symlink inside L2 cache dir must not create subdirectories in target"
    );
}

#[tokio::test]
async fn purge_namespace_evicts_all_auth_variants_and_preserves_shared_cas() {
    let dir = tempfile::tempdir().unwrap();
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 1024 * 1024).unwrap();
    let url = "https://commitcloud.example.com";
    let repo_a_tok1 = CacheScope::new_with_auth(url, "repo-a", Some("Bearer tok-1"));
    let repo_a_tok2 = CacheScope::new_with_auth(url, "repo-a", Some("Bearer tok-2"));
    let repo_b = CacheScope::new_with_auth(url, "repo-b", Some("Bearer tok-1"));

    let file_bytes = Bytes::from_static(b"shared blob content");
    let file_id = git_blob_id(&file_bytes);
    let view_id = vec![0x11; 64];
    let view_bytes = Bytes::from(
        View {
            head_ids: vec![vec![0xaa; 20]],
            ..Default::default()
        }
        .encode_to_vec(),
    );
    let op_id = vec![0x22; 64];
    let op_bytes = Bytes::from(
        Operation {
            view_id: view_id.clone(),
            parents: vec![vec![0x00; 16]],
            ..Default::default()
        }
        .encode_to_vec(),
    );
    let commit_id = vec![0x33; 20];
    let commit_bytes = Bytes::from(
        Commit {
            commit_id: commit_id.clone(),
            change_id: vec![0x44; 16],
            root_tree_id: vec![vec![0x55; 20]],
            description: "scoped commit".to_string(),
            ..Default::default()
        }
        .encode_to_vec(),
    );

    for scope in [&repo_a_tok1, &repo_a_tok2, &repo_b] {
        cache.put_write_through(scope, ObjectKind::File, &file_id, file_bytes.clone());
        cache.put_write_through(scope, ObjectKind::View, &view_id, view_bytes.clone());
        cache.put_write_through(scope, ObjectKind::Operation, &op_id, op_bytes.clone());
        cache.put_write_through(scope, ObjectKind::Commit, &commit_id, commit_bytes.clone());
    }
    let entries_before = cache.stats().l1_entries;
    let bytes_before = cache.stats().l1_bytes;
    assert_eq!(entries_before, 1 + 9); // 1 shared File + 3 scoped objects x 3 scopes
    assert!(bytes_before > 0);

    cache.purge_namespace(url, "repo-a").await;

    // Both credential variants of `repo-a` are purged from L1, authorized, and L2 disk.
    for scope in [&repo_a_tok1, &repo_a_tok2] {
        assert!(!cache.is_authorized(scope, ObjectKind::File, &file_id));
        assert_eq!(cache.lookup_cached(scope, ObjectKind::File, &file_id), None);
        assert_eq!(cache.lookup_cached(scope, ObjectKind::View, &view_id), None);
        assert_eq!(
            cache.lookup_cached(scope, ObjectKind::Operation, &op_id),
            None
        );
        assert_eq!(
            cache.lookup_cached(scope, ObjectKind::Commit, &commit_id),
            None
        );
    }
    assert!(
        !dir.path()
            .join("scopes")
            .join(repo_a_tok1.namespace_hex())
            .exists()
    );

    // `l1_entries` and `l1_bytes` drop accurately; shared CAS and `repo-b` stay intact.
    assert_eq!(cache.stats().l1_entries, 1 + 3);
    assert!(cache.stats().l1_bytes < bytes_before);
    assert!(cache.is_authorized(&repo_b, ObjectKind::File, &file_id));
    assert_eq!(
        cache.lookup_cached(&repo_b, ObjectKind::File, &file_id),
        Some(file_bytes.clone())
    );
    assert_eq!(
        cache.lookup_cached(&repo_b, ObjectKind::View, &view_id),
        Some(view_bytes.clone())
    );
    assert_eq!(
        cache.lookup_cached(&repo_b, ObjectKind::Operation, &op_id),
        Some(op_bytes.clone())
    );
    assert_eq!(
        cache.lookup_cached(&repo_b, ObjectKind::Commit, &commit_id),
        Some(commit_bytes.clone())
    );

    // Restarting from disk sees the purge too.
    let restarted = TwoTierCache::new(dir.path().to_path_buf(), 1024 * 1024).unwrap();
    assert_eq!(
        restarted.lookup_cached(&repo_a_tok1, ObjectKind::View, &view_id),
        None
    );
    assert_eq!(
        restarted.lookup_cached(&repo_a_tok2, ObjectKind::File, &file_id),
        None
    );
    assert_eq!(
        restarted.lookup_cached(&repo_b, ObjectKind::File, &file_id),
        Some(file_bytes)
    );
    assert_eq!(
        restarted.lookup_cached(&repo_b, ObjectKind::View, &view_id),
        Some(view_bytes)
    );
}

#[tokio::test]
async fn purge_namespace_blocks_inflight_fetch_resurrection_and_cross_delete_coalescing() {
    let dir = tempfile::tempdir().unwrap();
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 1024 * 1024).unwrap();
    let url = "http://127.0.0.1:8080";
    let scope = CacheScope::new_with_auth(url, "repo-race", Some("Bearer tok"));

    let view_id = vec![0x11; 16];
    let view_bytes = Bytes::from(
        View {
            head_ids: vec![vec![0xaa; 20]],
            ..Default::default()
        }
        .encode_to_vec(),
    );
    let file_bytes = Bytes::from_static(b"file-content");
    let file_id = {
        let mut hasher = Sha1::new();
        hasher.update(format!("blob {}\0", file_bytes.len()).as_bytes());
        hasher.update(&file_bytes);
        hasher.finalize().to_vec()
    };

    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let entered_c = Arc::clone(&entered);
    let release_c = Arc::clone(&release);
    let cache_c = cache.clone();
    let scope_c = scope.clone();
    let view_id_c = view_id.clone();
    let view_bytes_c = view_bytes.clone();

    let pre_delete_epoch = cache.purge_epoch();
    let inflight = tokio::spawn(async move {
        cache_c
            .get_or_fetch(&scope_c, ObjectKind::View, &view_id_c, || async move {
                entered_c.notify_one();
                release_c.notified().await;
                Ok(view_bytes_c)
            })
            .await
    });

    entered.notified().await;

    // Purge while the pre-delete fetch is still in flight.
    cache.purge_namespace(url, "repo-race").await;

    // A post-delete reader must NOT coalesce onto the pre-delete singleflight leader.
    let post_delete_res = cache
        .get_or_fetch(&scope, ObjectKind::View, &view_id, || async {
            Err(tonic::Status::not_found("repo deleted"))
        })
        .await;
    assert_eq!(
        post_delete_res.unwrap_err().code(),
        tonic::Code::NotFound,
        "post-delete fetch must not coalesce onto pre-delete singleflight leader"
    );

    // Now let the pre-delete fetch resolve; its cache write must be suppressed.
    release.notify_one();
    assert_eq!(inflight.await.unwrap().unwrap(), view_bytes);

    // Pre-purge write-through must also be suppressed.
    assert!(
        !cache
            .put_write_through_if_epoch_async(
                scope.clone(),
                ObjectKind::File,
                file_id.clone(),
                file_bytes,
                Some(pre_delete_epoch),
            )
            .await
    );

    assert_eq!(
        cache.lookup_cached(&scope, ObjectKind::View, &view_id),
        None
    );
    assert!(!cache.is_authorized(&scope, ObjectKind::File, &file_id));
    assert!(
        !dir.path()
            .join("scopes")
            .join(scope.namespace_hex())
            .exists()
    );
}

#[test]
fn init_prunes_legacy_flat_scope_dirs_and_preserves_v2_layout() {
    let dir = tempfile::tempdir().unwrap();
    let scopes_dir = dir.path().join("scopes");

    // Seed legacy 1-level `scopes/<scope_hex>/<kind>/...` directories.
    let legacy_view_dir = scopes_dir
        .join("deadbeef00000000000000000000000000000000000000000000000000000001")
        .join("views")
        .join("11")
        .join("22");
    let legacy_blob_dir = scopes_dir
        .join("deadbeef00000000000000000000000000000000000000000000000000000002")
        .join("blobs")
        .join("aa")
        .join("bb");
    fs::create_dir_all(&legacy_view_dir).unwrap();
    fs::create_dir_all(&legacy_blob_dir).unwrap();
    fs::write(legacy_view_dir.join("1122"), b"legacy view").unwrap();
    fs::write(legacy_blob_dir.join("aabb"), b"").unwrap();

    let cache = TwoTierCache::new(dir.path().to_path_buf(), 1024 * 1024).unwrap();
    assert!(
        !scopes_dir
            .join("deadbeef00000000000000000000000000000000000000000000000000000001")
            .exists(),
        "legacy 1-level views scope directory should be pruned on init"
    );
    assert!(
        !scopes_dir
            .join("deadbeef00000000000000000000000000000000000000000000000000000002")
            .exists(),
        "legacy 1-level blobs scope directory should be pruned on init"
    );

    let scope = CacheScope::new("https://commitcloud.example.com", "repo-v2");
    let file_bytes = Bytes::from_static(b"v2 preserved blob");
    let file_id = git_blob_id(&file_bytes);
    let view_id = vec![0x71; 16];
    let view_bytes = Bytes::from(
        View {
            head_ids: vec![vec![0xaa; 20]],
            ..Default::default()
        }
        .encode_to_vec(),
    );
    cache.put_write_through(&scope, ObjectKind::File, &file_id, file_bytes.clone());
    cache.put_write_through(&scope, ObjectKind::View, &view_id, view_bytes.clone());

    // Re-opening preserves all v2 2-level scope entries and shared CAS blobs.
    let reopened = TwoTierCache::new(dir.path().to_path_buf(), 1024 * 1024).unwrap();
    assert_eq!(
        reopened.lookup_cached(&scope, ObjectKind::File, &file_id),
        Some(file_bytes)
    );
    assert_eq!(
        reopened.lookup_cached(&scope, ObjectKind::View, &view_id),
        Some(view_bytes)
    );
}

#[tokio::test]
async fn pending_purge_suppresses_l2_reads_authorizations_and_write_backs_until_disk_removed() {
    let dir = tempfile::tempdir().unwrap();
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 1024 * 1024).unwrap();
    let url = "http://127.0.0.1:8080";
    let scope_a = CacheScope::new_with_auth(url, "repo-pending", Some("Bearer tok-a"));
    let scope_b = CacheScope::new_with_auth(url, "repo-other", Some("Bearer tok-a"));

    let view_id = vec![0x21; 16];
    let view_bytes = Bytes::from(
        View {
            head_ids: vec![vec![0xbb; 20]],
            ..Default::default()
        }
        .encode_to_vec(),
    );
    let file_bytes = Bytes::from_static(b"pending purge shared cas blob");
    let file_id = git_blob_id(&file_bytes);

    for scope in [&scope_a, &scope_b] {
        cache.put_write_through(scope, ObjectKind::View, &view_id, view_bytes.clone());
        cache.put_write_through(scope, ObjectKind::File, &file_id, file_bytes.clone());
    }
    let ns_dir = dir.path().join("scopes").join(scope_a.namespace_hex());
    assert!(ns_dir.exists());

    // Begin pending purge WITHOUT yet running disk removal: `ns_dir` still exists on disk,
    // yet every read, auth check, blob_size, ranged file read, write-through, and spool commit
    // for `repo-pending` must treat the namespace as uncached while `repo-other` stays warm.
    let guard = cache.begin_pending_purge(url, "repo-pending");
    assert!(ns_dir.exists());

    assert!(!cache.is_authorized(&scope_a, ObjectKind::File, &file_id));
    assert!(!cache.is_authorized(&scope_a, ObjectKind::View, &view_id));
    assert_eq!(
        cache.lookup_cached(&scope_a, ObjectKind::View, &view_id),
        None
    );
    assert_eq!(
        cache.lookup_cached(&scope_a, ObjectKind::File, &file_id),
        None
    );
    assert_eq!(cache.blob_size(&scope_a, &file_id), None);
    assert!(
        cache
            .read_cached_file_range(&scope_a, &file_id, 0, 0)
            .await
            .unwrap()
            .is_none()
    );

    // Attempting to authorize or write back into `repo-pending` while purge is pending must
    // be suppressed (including BlobSpooler commits).
    cache.authorize_scope(&scope_a, ObjectKind::File, &file_id);
    assert!(!cache.is_authorized(&scope_a, ObjectKind::File, &file_id));
    assert!(
        !cache
            .put_write_through_async(
                scope_a.clone(),
                ObjectKind::View,
                view_id.clone(),
                view_bytes.clone(),
            )
            .await
    );
    let mut spooler = cache.new_write_blob_spooler(Some(file_bytes.len() as u64));
    spooler.write_chunk(&file_bytes).await;
    assert!(!spooler.commit(scope_a.clone(), file_id.clone(), true).await);

    // Unrelated namespace remains unaffected.
    assert_eq!(
        cache.lookup_cached(&scope_b, ObjectKind::View, &view_id),
        Some(view_bytes.clone())
    );
    assert_eq!(
        cache.lookup_cached(&scope_b, ObjectKind::File, &file_id),
        Some(file_bytes.clone())
    );

    // Completing the blocking purge removes `ns_dir`, releases the guard, and allows fresh
    // writes afterward.
    cache.purge_namespace_blocking_with_guard(url, "repo-pending", guard);
    assert!(!ns_dir.exists());
    assert!(!cache.is_pending_purge_hex(scope_a.namespace_hex()));
    assert!(
        cache
            .put_write_through_async(
                scope_a.clone(),
                ObjectKind::View,
                view_id.clone(),
                view_bytes.clone(),
            )
            .await
    );
    assert_eq!(
        cache.lookup_cached(&scope_a, ObjectKind::View, &view_id),
        Some(view_bytes)
    );
}

#[cfg(unix)]
#[tokio::test]
async fn l2_files_and_markers_enforce_strict_0600_via_fchmod_independent_of_initial_mode() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();

    // Directly verify that `create_private_file_with_initial_mode` overrides both overly
    // restrictive (simulating umask 0o277/0o777) and overly permissive initial modes via
    // post-create `fchmod(0o600)` without mutating process-wide umask.
    for (name, initial_mode) in [
        ("restrictive_0400", 0o400u32),
        ("restrictive_0000", 0o000u32),
        ("permissive_0644", 0o644u32),
        ("permissive_0666", 0o666u32),
    ] {
        let p = dir.path().join(name);
        let f = create_private_file_with_initial_mode(&p, true, initial_mode).unwrap();
        let fd_mode = f.metadata().unwrap().permissions().mode() & 0o777;
        assert_eq!(
            fd_mode, 0o600,
            "post-create fchmod must restore 0600 for initial mode {initial_mode:o}"
        );
        drop(f);
        let path_mode = fs::metadata(&p).unwrap().permissions().mode() & 0o777;
        assert_eq!(path_mode, 0o600);
    }

    // Verify published L2 objects, scope auth markers, and spooled blobs all land at 0600.
    let cache_dir = dir.path().join("cache");
    let cache = TwoTierCache::new(cache_dir.clone(), 1024 * 1024).unwrap();
    let scope = CacheScope::new("http://127.0.0.1:8080", "proj-perms");

    let small_bytes = Bytes::from_static(b"small-blob-perms-check");
    let small_id = git_blob_id(&small_bytes);
    cache.put_write_through(&scope, ObjectKind::File, &small_id, small_bytes);
    let small_path = cache
        .object_path(&scope, ObjectKind::File, &small_id)
        .unwrap();
    assert_eq!(
        fs::metadata(&small_path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let marker_path = cache
        .inner
        .scoped_path(&scope, ObjectKind::File, &small_id)
        .unwrap();
    assert_eq!(
        fs::metadata(&marker_path).unwrap().permissions().mode() & 0o777,
        0o600
    );

    let spooled_bytes = vec![0x42u8; 64 * 1024];
    let spooled_id = git_blob_id(&spooled_bytes);
    let mut spooler = cache.new_write_blob_spooler(Some(spooled_bytes.len() as u64));
    spooler.write_chunk(&spooled_bytes).await;
    assert!(
        spooler
            .commit(scope.clone(), spooled_id.clone(), true)
            .await
    );
    let spooled_path = cache
        .object_path(&scope, ObjectKind::File, &spooled_id)
        .unwrap();
    assert_eq!(
        fs::metadata(&spooled_path).unwrap().permissions().mode() & 0o777,
        0o600
    );
}

#[test]
fn evict_l2_to_budget_evicts_oldest_first_honors_l2_hit_recency_and_stops_at_low_watermark() {
    let dir = tempfile::tempdir().unwrap();
    // Zero L1 budget so lookups always go through L2 and trigger mtime refresh.
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 0).unwrap();
    let scope = CacheScope::new("http://127.0.0.1:8080", "proj-evict");

    let mut blobs = Vec::new();
    let now = SystemTime::now();
    for i in 0u8..5 {
        let payload = Bytes::from(vec![i + 1; 1000]);
        let id = git_blob_id(&payload);
        cache.put_write_through(&scope, ObjectKind::File, &id, payload.clone());
        let path = cache.object_path(&scope, ObjectKind::File, &id).unwrap();
        // Set distinct historical mtimes: blob 0 oldest (10 min ago) .. blob 4 newest (6 min ago).
        let mtime = now - Duration::from_secs(600 - u64::from(i) * 60);
        fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
        blobs.push((id, payload, path));
    }

    // Perform an L2 hit on blob 0 (originally oldest) so its mtime refreshes to ~now.
    assert_eq!(
        cache.lookup_cached(&scope, ObjectKind::File, &blobs[0].0),
        Some(blobs[0].1.clone())
    );

    // Budget = 3500 bytes -> low watermark = 85% = 2975 bytes.
    // Total = 5000 > 3500 -> must evict oldest blobs (blob 1, blob 2, blob 3 -> 3000 bytes)
    // leaving 2000 bytes (<= 2975): blob 0 (refreshed on L2 hit) and blob 4 (newest).
    let stats = cache.evict_l2_to_budget(3500).unwrap();
    assert_eq!(stats.bytes_before, 5000);
    assert_eq!(stats.bytes_after, 2000);
    assert_eq!(stats.evicted_objects, 3);
    assert_eq!(stats.evicted_bytes, 3000);
    assert_eq!(stats.orphaned_markers_removed, 3);

    assert!(
        blobs[0].2.exists(),
        "hot blob refreshed on L2 hit must survive"
    );
    assert!(!blobs[1].2.exists(), "oldest un-hit blob 1 must be evicted");
    assert!(!blobs[2].2.exists(), "blob 2 must be evicted");
    assert!(
        !blobs[3].2.exists(),
        "blob 3 must be evicted to reach 85% low watermark"
    );
    assert!(
        blobs[4].2.exists(),
        "newest blob 4 must survive (low watermark stop)"
    );

    let snap = cache.stats();
    assert_eq!(snap.l2_evicted_objects, 3);
    assert_eq!(snap.l2_evicted_bytes, 3000);

    // Re-running under budget is a no-op (low watermark prevented thrashing).
    let second = cache.evict_l2_to_budget(3500).unwrap();
    assert_eq!(second.evicted_objects, 0);
    assert_eq!(second.evicted_bytes, 0);
    assert_eq!(second.bytes_after, 2000);

    // Passing budget == 0 disables eviction.
    let disabled = cache.evict_l2_to_budget(0).unwrap();
    assert_eq!(disabled, EvictionStats::default());
    assert!(blobs[0].2.exists() && blobs[4].2.exists());
}

#[test]
fn evict_l2_preserves_active_tmp_staging_and_run_files_and_cleans_orphaned_markers() {
    let dir = tempfile::tempdir().unwrap();
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 0).unwrap();
    let scope = CacheScope::new("http://127.0.0.1:8080", "proj-orphan");

    let keep_blob = Bytes::from(vec![0xaa; 500]);
    let keep_id = git_blob_id(&keep_blob);
    let evict_blob = Bytes::from(vec![0xbb; 1500]);
    let evict_id = git_blob_id(&evict_blob);
    cache.put_write_through(&scope, ObjectKind::File, &evict_id, evict_blob);
    let evict_path = cache
        .object_path(&scope, ObjectKind::File, &evict_id)
        .unwrap();
    let old = SystemTime::now() - Duration::from_secs(300);
    fs::File::options()
        .write(true)
        .open(&evict_path)
        .unwrap()
        .set_modified(old)
        .unwrap();
    cache.put_write_through(&scope, ObjectKind::File, &keep_id, keep_blob);

    // Plant an active `.tmp` file in the object shard directory, a staging file in `staging/`,
    // and daemon state files under `run/`: none may be touched or counted by eviction.
    let shard_tmp = evict_path.parent().unwrap().join(".tmp.99999.1.active");
    fs::write(&shard_tmp, vec![0xcc; 4000]).unwrap();
    let staging_tmp = dir.path().join("staging").join(".tmp.99999.2");
    fs::write(&staging_tmp, vec![0xdd; 4000]).unwrap();
    let run_dir = dir.path().join("run");
    fs::create_dir_all(&run_dir).unwrap();
    let daemon_json = run_dir.join("daemon.json");
    fs::write(&daemon_json, b"{}").unwrap();

    // Plant a pre-existing orphaned scope auth marker whose shared object does not exist.
    let orphan_id = vec![0xef; 20];
    cache.authorize_scope(&scope, ObjectKind::Tree, &orphan_id);
    let orphan_marker = cache
        .inner
        .scoped_path(&scope, ObjectKind::Tree, &orphan_id)
        .unwrap();
    assert!(orphan_marker.exists());
    assert!(cache.is_authorized(&scope, ObjectKind::Tree, &orphan_id));

    // Plant a stray non-ASCII UTF-8 filename inside `scopes/` to verify `evict_l2_to_budget`
    // handles unexpected filenames without panicking on UTF-8 char boundaries.
    let stray_non_ascii = orphan_marker.parent().unwrap().join("éééé");
    fs::write(&stray_non_ascii, b"").unwrap();

    let evict_marker = cache
        .inner
        .scoped_path(&scope, ObjectKind::File, &evict_id)
        .unwrap();
    let keep_marker = cache
        .inner
        .scoped_path(&scope, ObjectKind::File, &keep_id)
        .unwrap();
    assert!(evict_marker.exists() && keep_marker.exists());

    // Budget = 1000 bytes -> evicts `evict_blob` (1500) and cleans its marker, the
    // pre-existing orphaned tree marker, and the stray non-ASCII marker while leaving
    // `.tmp*`, `staging/`, `run/`, and `keep_blob` + its marker intact.
    let stats = cache.evict_l2_to_budget(1000).unwrap();
    assert_eq!(stats.bytes_before, 2000);
    assert_eq!(stats.bytes_after, 500);
    assert_eq!(stats.evicted_objects, 1);
    assert_eq!(stats.orphaned_markers_removed, 3);
    assert!(!stray_non_ascii.exists());

    assert!(
        shard_tmp.exists(),
        "active shard .tmp file must be preserved"
    );
    assert!(staging_tmp.exists(), "staging file must be preserved");
    assert!(daemon_json.exists(), "run/daemon.json must be preserved");
    assert!(
        cache
            .object_path(&scope, ObjectKind::File, &keep_id)
            .unwrap()
            .exists()
            && keep_marker.exists(),
        "surviving blob and its auth marker must stay intact"
    );
    assert!(
        !evict_marker.exists(),
        "evicted blob auth marker must be removed"
    );
    assert!(!orphan_marker.exists(), "orphaned marker must be removed");
    assert!(
        !cache.is_authorized(&scope, ObjectKind::File, &evict_id),
        "in-memory authorized cache must prune removed orphaned marker"
    );
    assert!(
        !cache.is_authorized(&scope, ObjectKind::Tree, &orphan_id),
        "in-memory authorized cache must prune pre-existing orphaned marker"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn evict_l2_unlinking_blob_does_not_corrupt_in_progress_range_read() {
    let dir = tempfile::tempdir().unwrap();
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 0).unwrap();
    let scope = CacheScope::new("http://127.0.0.1:8080", "proj-live-reader");

    // Create a large (> MAX_L1_OBJECT_BYTES = 4 MiB) blob so `read_cached_file_range` streams
    // directly from an open L2 file descriptor across multiple 64 KiB frames.
    let size = MAX_L1_OBJECT_BYTES + 256 * 1024;
    let content: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
    let file_id = git_blob_id(&content);
    let mut spooler = cache.new_write_blob_spooler(Some(size as u64));
    for chunk in content.chunks(CACHE_STREAM_CHUNK_BYTES) {
        spooler.write_chunk(chunk).await;
    }
    assert!(spooler.commit(scope.clone(), file_id.clone(), true).await);

    let blob_path = cache
        .object_path(&scope, ObjectKind::File, &file_id)
        .unwrap();
    assert!(blob_path.exists());

    // Start streaming the large blob from L2 and read the first chunk to ensure the reader
    // task holds the open file descriptor.
    let mut rx = cache
        .read_cached_file_range(&scope, &file_id, 0, 0)
        .await
        .unwrap()
        .expect("large blob should hit L2");
    let first = rx.recv().await.unwrap().unwrap();
    assert!(!first.is_empty());

    // Evict the blob from L2 while the range reader is mid-stream.
    let evict_stats = cache.evict_l2_to_budget(1024).unwrap();
    assert_eq!(evict_stats.evicted_objects, 1);
    assert!(!blob_path.exists(), "eviction must unlink the blob path");

    // The in-progress reader must finish streaming every remaining byte without error.
    let mut assembled = first;
    while let Some(chunk) = rx.recv().await {
        assembled.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(assembled, content);
}

#[tokio::test]
async fn spawn_l2_eviction_task_triggers_on_write_volume_and_stops_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 0).unwrap();
    let scope = CacheScope::new("http://127.0.0.1:8080", "proj-bg-evict");

    // `max_disk_bytes == 0` disables background eviction and returns `None`.
    let (_disabled_tx, disabled_rx) = watch::channel(false);
    assert!(
        cache
            .spawn_l2_eviction_task(0, disabled_rx, || {})
            .is_none()
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let evicted_signal = Arc::new(Notify::new());
    let evicted_signal_cb = Arc::clone(&evicted_signal);
    let handle = cache
        .spawn_l2_eviction_task(2000, shutdown_rx, move || {
            evicted_signal_cb.notify_one();
        })
        .expect("non-zero budget should spawn background eviction task");

    // Write three 1000-byte blobs (total 3000 > 2000 budget, trigger = 200 bytes) so the
    // background task wakes early on write volume without waiting for the 60s periodic tick.
    let now = SystemTime::now();
    for i in 0u8..3 {
        let payload = Bytes::from(vec![i + 10; 1000]);
        let id = git_blob_id(&payload);
        cache.put_write_through(&scope, ObjectKind::File, &id, payload);
        if i == 0 {
            let p = cache.object_path(&scope, ObjectKind::File, &id).unwrap();
            let _ = fs::File::options()
                .write(true)
                .open(&p)
                .and_then(|f| f.set_modified(now - Duration::from_secs(120)));
        }
    }

    tokio::time::timeout(Duration::from_secs(3), evicted_signal.notified())
        .await
        .expect("write-volume notification should wake background eviction well before 60s");
    assert!(
        cache.stats().l2_evicted_objects >= 1,
        "background sweep should record evicted L2 objects"
    );

    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("eviction task must exit promptly on shutdown signal")
        .expect("eviction task must not panic");
}

#[test]
fn evict_l2_preserves_l1_resident_shared_objects_and_l1_only_entries() {
    let dir = tempfile::tempdir().unwrap();
    // Each 1000-byte shared File has L1 weight 1000 + 64 (upstream_hex) + 20 (id) + 64 = 1148 bytes,
    // so a 2500-byte L1 budget holds at most two 1000-byte blobs at once.
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 2500).unwrap();
    let scope = CacheScope::new("http://127.0.0.1:8080", "proj-l1-hot");

    let cold1 = Bytes::from(vec![1u8; 1000]);
    let cold2 = Bytes::from(vec![2u8; 1000]);
    let hot = Bytes::from(vec![3u8; 1000]);
    let warm = Bytes::from(vec![4u8; 1000]);
    let cold1_id = git_blob_id(&cold1);
    let cold2_id = git_blob_id(&cold2);
    let hot_id = git_blob_id(&hot);
    let warm_id = git_blob_id(&warm);

    for (id, payload) in [
        (&cold1_id, &cold1),
        (&cold2_id, &cold2),
        (&hot_id, &hot),
        (&warm_id, &warm),
    ] {
        cache.put_write_through(&scope, ObjectKind::File, id, payload.clone());
    }
    assert_eq!(cache.stats().l1_entries, 2);

    // Give `hot` (resident in L1) the OLDEST L2 mtime on disk, simulating a hot L1 object whose
    // on-disk mtime is never refreshed by L1 hits.
    let now = SystemTime::now();
    for (id, age_secs) in [
        (&hot_id, 600u64),
        (&cold1_id, 300),
        (&cold2_id, 240),
        (&warm_id, 60),
    ] {
        let p = cache.object_path(&scope, ObjectKind::File, id).unwrap();
        fs::File::options()
            .write(true)
            .open(&p)
            .unwrap()
            .set_modified(now - Duration::from_secs(age_secs))
            .unwrap();
    }

    // Over-budget sweep evicts cold non-L1 entries (`cold1`, `cold2`) before L1-resident `hot`.
    let stats = cache.evict_l2_to_budget(2500).unwrap();
    assert_eq!(stats.evicted_objects, 2);
    assert_eq!(stats.bytes_after, 2000);
    assert!(
        !cache
            .object_path(&scope, ObjectKind::File, &cold1_id)
            .unwrap()
            .exists()
    );
    assert!(
        !cache
            .object_path(&scope, ObjectKind::File, &cold2_id)
            .unwrap()
            .exists()
    );
    assert!(
        cache
            .object_path(&scope, ObjectKind::File, &hot_id)
            .unwrap()
            .exists()
    );
    assert!(
        cache
            .object_path(&scope, ObjectKind::File, &warm_id)
            .unwrap()
            .exists()
    );

    let l1_hits_before = cache.stats().l1_hits;
    assert_eq!(
        cache.lookup_cached(&scope, ObjectKind::File, &hot_id),
        Some(hot.clone())
    );
    assert_eq!(cache.stats().l1_hits, l1_hits_before + 1);

    // When disk budget is smaller than L1, evicting L1-resident files from L2 disk still
    // preserves their authorization so L1 RAM hits continue working.
    let tight = cache.evict_l2_to_budget(1100).unwrap();
    assert_eq!(tight.evicted_objects, 2);
    assert_eq!(tight.bytes_after, 0);
    assert_eq!(tight.orphaned_markers_removed, 0);
    assert!(
        !cache
            .object_path(&scope, ObjectKind::File, &hot_id)
            .unwrap()
            .exists()
    );
    assert!(
        !cache
            .object_path(&scope, ObjectKind::File, &warm_id)
            .unwrap()
            .exists()
    );

    let l1_hits_before_tight = cache.stats().l1_hits;
    let l2_hits_before_tight = cache.stats().l2_hits;
    assert_eq!(
        cache.lookup_cached(&scope, ObjectKind::File, &hot_id),
        Some(hot)
    );
    assert_eq!(
        cache.lookup_cached(&scope, ObjectKind::File, &warm_id),
        Some(warm)
    );
    assert_eq!(cache.stats().l1_hits, l1_hits_before_tight + 2);
    assert_eq!(cache.stats().l2_hits, l2_hits_before_tight);

    // Once `hot` and `warm` are displaced from L1, a subsequent sweep cleans up their now
    // orphaned markers and in-memory authorization entries.
    let newer1 = Bytes::from(vec![5u8; 1000]);
    let newer2 = Bytes::from(vec![6u8; 1000]);
    cache.put_write_through(&scope, ObjectKind::File, &git_blob_id(&newer1), newer1);
    cache.put_write_through(&scope, ObjectKind::File, &git_blob_id(&newer2), newer2);
    let cleanup = cache.evict_l2_to_budget(10_000).unwrap();
    assert_eq!(cleanup.evicted_objects, 0);
    assert_eq!(cleanup.orphaned_markers_removed, 2);
    assert!(!cache.is_authorized(&scope, ObjectKind::File, &hot_id));
    assert!(!cache.is_authorized(&scope, ObjectKind::File, &warm_id));

    // L1-only cached shared objects (`max_l2_object_bytes == 0` or failed L2 write) are never
    // invalidated by under-budget eviction sweeps.
    let dir_l1_only = tempfile::tempdir().unwrap();
    let l1_only =
        TwoTierCache::new_with_l2_object_cap(dir_l1_only.path().to_path_buf(), 1024 * 1024, 0)
            .unwrap();
    let payload = Bytes::from_static(b"l1-only-shared-blob");
    let id = git_blob_id(&payload);
    l1_only.put_write_through(&scope, ObjectKind::File, &id, payload.clone());
    assert!(
        !l1_only
            .object_path(&scope, ObjectKind::File, &id)
            .unwrap()
            .exists()
    );
    let under_budget = l1_only.evict_l2_to_budget(1024 * 1024).unwrap();
    assert_eq!(under_budget.orphaned_markers_removed, 0);
    assert!(l1_only.is_authorized(&scope, ObjectKind::File, &id));
    assert_eq!(
        l1_only.lookup_cached(&scope, ObjectKind::File, &id),
        Some(payload)
    );
    assert_eq!(l1_only.stats().l1_hits, 1);
}

#[test]
fn evict_l2_prioritizes_oversized_files_without_wiping_warm_entries_and_caps_object_size() {
    assert_eq!(
        effective_max_l2_object_bytes(0),
        DEFAULT_MAX_L2_OBJECT_BYTES
    );
    assert_eq!(
        effective_max_l2_object_bytes(10 * 1024 * 1024 * 1024),
        DEFAULT_MAX_L2_OBJECT_BYTES
    );
    let cap_128_mb = effective_max_l2_object_bytes(128 * 1024 * 1024);
    assert_eq!(cap_128_mb, (128 * 1024 * 1024 * 85) / 100);

    let dir = tempfile::tempdir().unwrap();
    // Seed 3 older warm blobs (2000 bytes each = 6000 bytes) and 1 newer oversized blob (9000
    // bytes, larger than the 85% low watermark of 8500 bytes for a 10_000-byte disk budget).
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 0).unwrap();
    let scope = CacheScope::new("http://127.0.0.1:8080", "proj-oversized");

    let now = SystemTime::now();
    let mut warm_paths = Vec::new();
    for i in 0u8..3 {
        let payload = Bytes::from(vec![i + 1; 2000]);
        let id = git_blob_id(&payload);
        cache.put_write_through(&scope, ObjectKind::File, &id, payload);
        let p = cache.object_path(&scope, ObjectKind::File, &id).unwrap();
        fs::File::options()
            .write(true)
            .open(&p)
            .unwrap()
            .set_modified(now - Duration::from_secs(600 - u64::from(i) * 60))
            .unwrap();
        warm_paths.push(p);
    }

    let oversized = Bytes::from(vec![0xee; 9000]);
    let oversized_id = git_blob_id(&oversized);
    cache.put_write_through(&scope, ObjectKind::File, &oversized_id, oversized);
    let oversized_path = cache
        .object_path(&scope, ObjectKind::File, &oversized_id)
        .unwrap();
    assert!(oversized_path.exists());

    // Budget = 10_000 (low watermark = 8_500): evicting the oversized blob first drops usage from
    // 15_000 to 6_000 <= 8_500 without wiping any of the older warm entries.
    let stats = cache.evict_l2_to_budget(10_000).unwrap();
    assert_eq!(stats.bytes_before, 15_000);
    assert_eq!(stats.bytes_after, 6_000);
    assert_eq!(stats.evicted_objects, 1);
    assert_eq!(stats.evicted_bytes, 9_000);
    assert!(
        !oversized_path.exists(),
        "oversized blob must be evicted first"
    );
    for (idx, p) in warm_paths.iter().enumerate() {
        assert!(
            p.exists(),
            "warm blob {idx} must survive oversized eviction"
        );
    }

    // With `effective_max_l2_object_bytes(10_000)` applied, a 9000-byte blob is never written to L2.
    let dir_capped = tempfile::tempdir().unwrap();
    let capped = TwoTierCache::new_with_l2_object_cap(
        dir_capped.path().to_path_buf(),
        0,
        effective_max_l2_object_bytes(10_000),
    )
    .unwrap();
    let big = Bytes::from(vec![0xdd; 9000]);
    let big_id = git_blob_id(&big);
    capped.put_write_through(&scope, ObjectKind::File, &big_id, big);
    assert!(
        !capped
            .object_path(&scope, ObjectKind::File, &big_id)
            .unwrap()
            .exists(),
        "blob exceeding low-watermark cap must skip L2 caching"
    );
}

#[test]
fn evict_l2_to_budget_cancellable_stops_promptly_and_resets_write_counter_before_walk() {
    let dir = tempfile::tempdir().unwrap();
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 0).unwrap();
    let scope = CacheScope::new("http://127.0.0.1:8080", "proj-cancel");

    let mut paths = Vec::new();
    for i in 0u8..5 {
        let payload = Bytes::from(vec![i + 20; 1000]);
        let id = git_blob_id(&payload);
        cache.put_write_through(&scope, ObjectKind::File, &id, payload);
        paths.push(cache.object_path(&scope, ObjectKind::File, &id).unwrap());
    }

    // Pre-cancelled sweep exits immediately without modifying files.
    let cancelled = cache.evict_l2_to_budget_cancellable(1000, || true).unwrap();
    assert_eq!(cancelled, EvictionStats::default());
    assert!(paths.iter().all(|p| p.exists()));

    // `l2_bytes_written_since_sweep` is cleared BEFORE walking so concurrent writes recorded
    // while the sweep runs (observed on poll >= 1 during the directory walk) are preserved
    // for the next trigger instead of being zeroed out at the end of the sweep.
    cache
        .inner
        .l2_bytes_written_since_sweep
        .store(9999, Ordering::Relaxed);
    let walk_polls = AtomicUsize::new(0);
    let stats = cache
        .evict_l2_to_budget_cancellable(10_000, || {
            if walk_polls.fetch_add(1, Ordering::Relaxed) == 1 {
                cache.inner.record_l2_bytes_written(777);
            }
            false
        })
        .unwrap();
    assert_eq!(stats.evicted_objects, 0);
    assert!(
        walk_polls.load(Ordering::Relaxed) > 1,
        "sweep should poll cancellation during walk"
    );
    assert_eq!(
        cache
            .inner
            .l2_bytes_written_since_sweep
            .load(Ordering::Relaxed),
        777,
        "bytes written concurrently during sweep must not be discarded when sweep finishes"
    );

    // Cancellation triggered mid-walk stops early without evicting any objects.
    let mid_walk_polls = AtomicUsize::new(0);
    let partial_walk = cache
        .evict_l2_to_budget_cancellable(1000, || {
            mid_walk_polls.fetch_add(1, Ordering::Relaxed) >= 3
        })
        .unwrap();
    assert_eq!(partial_walk.evicted_objects, 0);
    assert!(paths.iter().all(|p| p.exists()));

    // Cancellation triggered mid-eviction stops after the already-evicted object and records
    // partial eviction metrics accurately without deleting remaining files.
    let partial_evict = cache
        .evict_l2_to_budget_cancellable(1000, || paths.iter().any(|p| !p.exists()))
        .unwrap();
    assert_eq!(partial_evict.evicted_objects, 1);
    assert_eq!(partial_evict.evicted_bytes, 1000);
    assert_eq!(paths.iter().filter(|p| p.exists()).count(), 4);
    assert_eq!(cache.stats().l2_evicted_objects, 1);
    assert_eq!(cache.stats().l2_evicted_bytes, 1000);
}

#[test]
fn is_authorized_slow_path_serializes_with_orphan_pruning_scope_io_lock() {
    use std::sync::Barrier;
    use std::sync::atomic::AtomicBool;

    let dir = tempfile::tempdir().unwrap();
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 1024 * 1024).unwrap();
    let scope = CacheScope::new("http://127.0.0.1:8080", "proj-auth-race");
    let payload = Bytes::from_static(b"shared-blob-for-toctou-check");
    let id = git_blob_id(&payload);

    cache.put_write_through(&scope, ObjectKind::File, &id, payload);
    let marker = cache
        .inner
        .scoped_path(&scope, ObjectKind::File, &id)
        .unwrap();
    assert!(marker.exists());

    // Simulate the state right before an orphan-pruning batch unlinks `marker`: the shared
    // object is no longer in L1 or L2 and the in-memory `authorized` map is cold.
    let l1_key = super::super::CacheInner::l1_key(&scope, ObjectKind::File, &id);
    cache.inner.l1.lock().unwrap().remove(&l1_key);
    fs::remove_file(cache.object_path(&scope, ObjectKind::File, &id).unwrap()).unwrap();
    cache.inner.authorized.lock().unwrap().clear();

    let barrier = Arc::new(Barrier::new(2));
    let finished = Arc::new(AtomicBool::new(false));

    let write_guard = cache.inner.scope_io_lock.write().unwrap();
    let handle = std::thread::spawn({
        let cache = cache.clone();
        let scope = scope.clone();
        let id = id.clone();
        let barrier = Arc::clone(&barrier);
        let finished = Arc::clone(&finished);
        move || {
            barrier.wait();
            let auth = cache.is_authorized(&scope, ObjectKind::File, &id);
            finished.store(true, Ordering::SeqCst);
            auth
        }
    });

    barrier.wait();
    std::thread::sleep(Duration::from_millis(20));
    assert!(
        !finished.load(Ordering::SeqCst),
        "cold is_authorized slow path must wait for scope_io_lock.write() orphan pruning"
    );

    // Complete orphan pruning under the write lock before releasing it.
    fs::remove_file(&marker).unwrap();
    cache.inner.authorized.lock().unwrap().pop(&(
        scope.namespace_hex.clone(),
        scope.scope_hex.clone(),
        ObjectKind::File,
        id.clone(),
    ));
    drop(write_guard);

    assert!(
        !handle.join().unwrap(),
        "is_authorized must return false after concurrent orphan pruning removes the marker"
    );
    assert!(
        !cache
            .inner
            .is_authorized_in_memory(&scope, ObjectKind::File, &id),
        "pruned auth entry must not be re-inserted into in-memory authorized cache"
    );
}

#[test]
fn is_authorized_locked_does_not_reenter_scope_io_lock_with_queued_writer() {
    use std::sync::{Barrier, mpsc};
    use std::time::Instant;

    let dir = tempfile::tempdir().unwrap();
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 1024 * 1024).unwrap();
    let scope = CacheScope::new("http://127.0.0.1:8080", "proj-reentrant-guard");
    let tree_id = vec![0x7a; 20];
    let missing_file_id = git_blob_id(b"never-cached");

    cache.put_write_through(
        &scope,
        ObjectKind::Tree,
        &tree_id,
        tree_payload(&tree_id, "shared-tree"),
    );
    // Clear in-memory `authorized` so `is_authorized_locked` must take the cold on-disk marker
    // check path while already holding the caller's `scope_io_lock.read()` guard.
    cache.inner.authorized.lock().unwrap().clear();

    let barrier = Arc::new(Barrier::new(2));
    let (reader_tx, reader_rx) = mpsc::channel();
    let (writer_tx, writer_rx) = mpsc::channel();

    let reader_handle = std::thread::spawn({
        let cache = cache.clone();
        let scope = scope.clone();
        let tree_id = tree_id.clone();
        let missing_file_id = missing_file_id.clone();
        let barrier = Arc::clone(&barrier);
        move || {
            let outer_guard = cache.inner.scope_io_lock.read().unwrap();
            barrier.wait();
            // Wait until the writer thread queues on `scope_io_lock.write()`. On Linux's
            // writer-preferring `RwLock`, `try_read()` fails with `WouldBlock` as soon as the
            // writer blocks; any re-entrant `.read()` inside `is_authorized_locked` would then
            // deadlock permanently.
            let wait_start = Instant::now();
            while cache.inner.scope_io_lock.try_read().is_ok()
                && wait_start.elapsed() < Duration::from_millis(500)
            {
                std::thread::yield_now();
            }
            let tree_auth =
                cache
                    .inner
                    .is_authorized_locked(&scope, ObjectKind::Tree, &tree_id, &outer_guard);
            let missing_auth = cache.inner.is_authorized_locked(
                &scope,
                ObjectKind::File,
                &missing_file_id,
                &outer_guard,
            );
            drop(outer_guard);
            let _ = reader_tx.send((tree_auth, missing_auth));
        }
    });

    let writer_handle = std::thread::spawn({
        let cache = cache.clone();
        let barrier = Arc::clone(&barrier);
        move || {
            barrier.wait();
            let write_guard = cache.inner.scope_io_lock.write().unwrap();
            drop(write_guard);
            let _ = writer_tx.send(());
        }
    });

    let (tree_auth, missing_auth) = reader_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("is_authorized_locked deadlocked under queued scope_io_lock.write() contention");
    writer_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("queued scope_io_lock writer must unblock once reader finishes");

    reader_handle.join().unwrap();
    writer_handle.join().unwrap();

    assert!(
        tree_auth,
        "cold on-disk auth marker must authorize shared Tree without re-acquiring scope_io_lock"
    );
    assert!(
        !missing_auth,
        "missing auth marker must return false without re-acquiring scope_io_lock"
    );
    assert!(
        cache
            .inner
            .is_authorized_in_memory(&scope, ObjectKind::Tree, &tree_id),
        "cold marker hit must populate in-memory authorized cache"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_is_authorized_and_lookup_cached_complete_under_concurrent_purge_namespace() {
    use std::sync::atomic::AtomicBool;

    let dir = tempfile::tempdir().unwrap();
    let url = "http://127.0.0.1:8080";
    let reader_scope = CacheScope::new(url, "proj-reader");
    let purged_scope = CacheScope::new(url, "proj-purged");

    let mut trees = Vec::new();
    let mut files = Vec::new();
    {
        let seed_cache = TwoTierCache::new(dir.path().to_path_buf(), 1024 * 1024).unwrap();
        for i in 0u8..32 {
            let tree_id = vec![i.wrapping_add(1); 20];
            let tree_bytes = tree_payload(&tree_id, &format!("entry-{i}"));
            seed_cache.put_write_through(
                &reader_scope,
                ObjectKind::Tree,
                &tree_id,
                tree_bytes.clone(),
            );
            trees.push((tree_id, tree_bytes));

            let file_bytes = Bytes::from(format!("shared-file-payload-{i}"));
            let file_id = git_blob_id(&file_bytes);
            seed_cache.put_write_through(
                &reader_scope,
                ObjectKind::File,
                &file_id,
                file_bytes.clone(),
            );
            files.push((file_id, file_bytes));
        }
    }

    // Reopen over the same L2 dir with completely cold L1 and `authorized` caches.
    let cache = Arc::new(TwoTierCache::new(dir.path().to_path_buf(), 1024 * 1024).unwrap());
    let trees = Arc::new(trees);
    let files = Arc::new(files);
    let stop = Arc::new(AtomicBool::new(false));

    let purge_task = tokio::spawn({
        let cache = Arc::clone(&cache);
        let purged_scope = purged_scope.clone();
        let stop = Arc::clone(&stop);
        async move {
            let orphan_id = vec![0xee; 20];
            let mut rounds = 0usize;
            while !stop.load(Ordering::Acquire) || rounds < 8 {
                cache.authorize_scope(&purged_scope, ObjectKind::Tree, &orphan_id);
                let evict_cache = Arc::clone(&cache);
                let _ = tokio::task::spawn_blocking(move || {
                    evict_cache.evict_l2_to_budget(100 * 1024 * 1024)
                })
                .await;
                cache.purge_namespace(url, "proj-purged").await;
                rounds += 1;
            }
        }
    });

    let mut readers = tokio::task::JoinSet::new();
    for worker in 0..4usize {
        let cache = Arc::clone(&cache);
        let reader_scope = reader_scope.clone();
        let trees = Arc::clone(&trees);
        let files = Arc::clone(&files);
        readers.spawn_blocking(move || {
            for round in 0..4 {
                if worker == 0 && round > 0 {
                    // Clearing `authorized` forces `is_authorized` and `lookup_cached` back onto
                    // the cold on-disk marker slow path inside `is_authorized_locked`.
                    cache.inner.authorized.lock().unwrap().clear();
                }
                for (tree_id, _) in trees.iter() {
                    assert!(
                        cache.is_authorized(&reader_scope, ObjectKind::Tree, tree_id),
                        "reader_scope shared Tree must stay authorized under concurrent purges"
                    );
                }
                for (file_id, expected) in files.iter() {
                    assert_eq!(
                        cache.lookup_cached(&reader_scope, ObjectKind::File, file_id),
                        Some(expected.clone()),
                        "reader_scope shared File must resolve from L1/L2 under concurrent purges"
                    );
                }
            }
        });
    }

    tokio::time::timeout(Duration::from_secs(15), async {
        while let Some(res) = readers.join_next().await {
            res.unwrap();
        }
        stop.store(true, Ordering::Release);
        purge_task.await.unwrap();
    })
    .await
    .expect("cold is_authorized / lookup_cached deadlocked under concurrent purge_namespace");
}

#[tokio::test]
async fn read_blob_spooler_populates_l1_when_l2_disabled_or_capped_below_l1_limit() {
    let scope = CacheScope::new("http://127.0.0.1:8080", "proj-spool-l1");

    // Case 1: L2 disabled (`max_l2_object_bytes == 0`), L1 enabled (1 MiB).
    let dir_no_l2 = tempfile::tempdir().unwrap();
    let no_l2 =
        TwoTierCache::new_with_l2_object_cap(dir_no_l2.path().to_path_buf(), 1024 * 1024, 0)
            .unwrap();
    let fits_l1 = Bytes::from(
        (0..128 * 1024u32)
            .map(|i| (i % 251) as u8)
            .collect::<Vec<u8>>(),
    );
    let fits_l1_id = git_blob_id(&fits_l1);
    let mut spooler = no_l2.new_read_blob_spooler();
    for chunk in fits_l1.chunks(CACHE_STREAM_CHUNK_BYTES) {
        spooler.write_chunk(chunk).await;
    }
    assert!(
        spooler
            .commit(scope.clone(), fits_l1_id.clone(), false)
            .await
    );
    assert!(
        !no_l2
            .object_path(&scope, ObjectKind::File, &fits_l1_id)
            .unwrap()
            .exists()
    );
    assert_eq!(
        fs::read_dir(no_l2.staging_dir().unwrap()).unwrap().count(),
        0
    );
    assert_eq!(no_l2.stats().l2_write_errors, 0);
    assert_eq!(
        no_l2.lookup_cached(&scope, ObjectKind::File, &fits_l1_id),
        Some(fits_l1)
    );
    assert_eq!(no_l2.stats().l1_hits, 1);
    assert_eq!(no_l2.stats().l2_hits, 0);

    // Payload exceeding L1 budget disables cleanly without creating staging or L2 files.
    let too_big_for_l1 = vec![0xab; 1024 * 1024 + CACHE_STREAM_CHUNK_BYTES];
    let too_big_id = git_blob_id(&too_big_for_l1);
    let mut spooler = no_l2.new_read_blob_spooler();
    for chunk in too_big_for_l1.chunks(CACHE_STREAM_CHUNK_BYTES) {
        spooler.write_chunk(chunk).await;
    }
    assert!(
        !spooler
            .commit(scope.clone(), too_big_id.clone(), false)
            .await
    );
    assert!(!no_l2.is_authorized(&scope, ObjectKind::File, &too_big_id));
    assert!(
        !no_l2
            .object_path(&scope, ObjectKind::File, &too_big_id)
            .unwrap()
            .exists()
    );
    assert_eq!(
        fs::read_dir(no_l2.staging_dir().unwrap()).unwrap().count(),
        0
    );
    assert_eq!(no_l2.stats().l2_write_errors, 0);

    // Case 2: `0 < max_l2_object_bytes < payload.len() <= MAX_L1_OBJECT_BYTES`.
    let dir_small_l2 = tempfile::tempdir().unwrap();
    let small_l2 = TwoTierCache::new_with_l2_object_cap(
        dir_small_l2.path().to_path_buf(),
        8 * 1024 * 1024,
        128 * 1024,
    )
    .unwrap();
    let between = Bytes::from(
        (0..256 * 1024u32)
            .map(|i| (i % 199) as u8)
            .collect::<Vec<u8>>(),
    );
    let between_id = git_blob_id(&between);
    let mut spooler = small_l2.new_read_blob_spooler();
    for chunk in between.chunks(CACHE_STREAM_CHUNK_BYTES) {
        spooler.write_chunk(chunk).await;
    }
    assert!(
        spooler
            .commit(scope.clone(), between_id.clone(), false)
            .await
    );
    assert!(
        !small_l2
            .object_path(&scope, ObjectKind::File, &between_id)
            .unwrap()
            .exists(),
        "blob above max_l2_object_bytes must not be written to L2"
    );
    assert_eq!(
        fs::read_dir(small_l2.staging_dir().unwrap())
            .unwrap()
            .count(),
        0
    );
    assert_eq!(small_l2.stats().l2_write_errors, 0);
    assert_eq!(
        small_l2.lookup_cached(&scope, ObjectKind::File, &between_id),
        Some(between)
    );
    assert_eq!(small_l2.stats().l1_hits, 1);
    assert_eq!(small_l2.stats().l2_hits, 0);

    // Payload exceeding `MAX_L1_OBJECT_BYTES` (and `max_l2_object_bytes`) must drop RAM buffer
    // and switch to Disabled rather than spilling to disk.
    let over_both = vec![0xcd; MAX_L1_OBJECT_BYTES + CACHE_STREAM_CHUNK_BYTES];
    let over_both_id = git_blob_id(&over_both);
    let mut spooler = small_l2.new_read_blob_spooler();
    for chunk in over_both.chunks(CACHE_STREAM_CHUNK_BYTES) {
        spooler.write_chunk(chunk).await;
    }
    assert!(
        !spooler
            .commit(scope.clone(), over_both_id.clone(), false)
            .await
    );
    assert!(!small_l2.is_authorized(&scope, ObjectKind::File, &over_both_id));
    assert!(
        !small_l2
            .object_path(&scope, ObjectKind::File, &over_both_id)
            .unwrap()
            .exists()
    );
    assert_eq!(
        fs::read_dir(small_l2.staging_dir().unwrap())
            .unwrap()
            .count(),
        0
    );
    assert_eq!(small_l2.stats().l2_write_errors, 0);

    // Case 3: Both L1 and L2 disabled (`max_bytes == 0` and `max_l2_object_bytes == 0`).
    let dir_none = tempfile::tempdir().unwrap();
    let neither =
        TwoTierCache::new_with_l2_object_cap(dir_none.path().to_path_buf(), 0, 0).unwrap();
    let tiny = b"hello";
    let tiny_id = git_blob_id(tiny);
    let mut spooler = neither.new_read_blob_spooler();
    spooler.write_chunk(tiny).await;
    assert!(!spooler.commit(scope.clone(), tiny_id.clone(), false).await);
    assert!(!neither.is_authorized(&scope, ObjectKind::File, &tiny_id));
    assert!(
        !neither
            .object_path(&scope, ObjectKind::File, &tiny_id)
            .unwrap()
            .exists()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn commit_staged_disk_file_syncs_before_acquiring_scope_io_lock_for_rename() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 1024 * 1024).unwrap();
    let scope = CacheScope::new("http://127.0.0.1:8080", "proj-spool-lock");

    let payload: Vec<u8> = (0..64 * 1024u32).map(|i| (i % 251) as u8).collect();
    let file_id = git_blob_id(&payload);
    let mut spooler = cache.new_write_blob_spooler(Some(payload.len() as u64));
    spooler.write_chunk(&payload).await;

    let staging_entries: Vec<_> = fs::read_dir(cache.staging_dir().unwrap())
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(staging_entries.len(), 1, "expected one staged temp file");
    let staging_path = staging_entries[0].clone();
    fs::set_permissions(&staging_path, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(
        fs::metadata(&staging_path).unwrap().permissions().mode() & 0o777,
        0o644
    );

    let dst_path = cache
        .object_path(&scope, ObjectKind::File, &file_id)
        .unwrap();
    assert!(!dst_path.exists());

    // Hold `scope_io_lock.write()` on a dedicated OS thread so this async test never holds a
    // `std::sync` lock guard across `.await` points.
    let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let inner_for_lock = Arc::clone(&cache.inner);
    let lock_holder = std::thread::spawn(move || {
        let _write_guard = inner_for_lock.scope_io_lock.write().unwrap();
        let _ = locked_tx.send(());
        let _ = release_rx.recv();
    });
    locked_rx.await.unwrap();

    let commit_task = tokio::spawn(spooler.commit(scope.clone(), file_id.clone(), true));

    // While `write_guard` is held, `set_file_private` + `sync_all` must run and tighten the
    // staging file back to `0600`, while `rename` stays blocked behind `scope_io_lock.read()`.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let mode = fs::metadata(&staging_path).unwrap().permissions().mode() & 0o777;
        if mode == 0o600 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for staging file mode to tighten to 0600 while write lock held (got {mode:o})"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        !dst_path.exists(),
        "L2 rename must remain serialized behind scope_io_lock.read()"
    );
    assert!(
        !commit_task.is_finished(),
        "commit must not complete while scope_io_lock.write() is held"
    );

    drop(release_tx);
    tokio::task::spawn_blocking(move || lock_holder.join().unwrap())
        .await
        .unwrap();

    assert!(commit_task.await.unwrap());
    assert!(dst_path.exists(), "L2 object must exist after commit");
    assert_eq!(
        fs::metadata(&dst_path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        fs::read_dir(cache.staging_dir().unwrap()).unwrap().count(),
        0,
        "staging directory must be empty after commit"
    );
    assert!(cache.is_authorized(&scope, ObjectKind::File, &file_id));
    assert_eq!(cache.stats().l2_write_errors, 0);
}

#[test]
fn evict_l2_prunes_empty_shard_and_scope_dirs_while_preserving_roots_siblings_and_tmp_files() {
    use cc_common::backend::Commit;
    use prost::Message as _;

    let dir = tempfile::tempdir().unwrap();
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 0).unwrap();

    // Scope 1: every object (shared File + scoped Commit) will be evicted so its entire
    // `objects/<upstream1>` and `scopes/<scope1>` trees must be removed.
    let scope1 = CacheScope::new("http://127.0.0.1:8081", "proj-prune-all");
    let file1 = Bytes::from(vec![0x11; 1000]);
    let file1_id = git_blob_id(&file1);
    cache.put_write_through(&scope1, ObjectKind::File, &file1_id, file1);

    let commit1_id = vec![0xaa; 20];
    let commit1_bytes = Bytes::from(
        Commit {
            commit_id: commit1_id.clone(),
            change_id: vec![0x22; 16],
            root_tree_id: vec![cc_common::EMPTY_TREE_ID_BYTES.to_vec()],
            description: "prune-me".to_string(),
            ..Default::default()
        }
        .encode_to_vec(),
    );
    cache.put_write_through(&scope1, ObjectKind::Commit, &commit1_id, commit1_bytes);

    let file1_path = cache
        .object_path(&scope1, ObjectKind::File, &file1_id)
        .unwrap();
    let commit1_path = cache
        .object_path(&scope1, ObjectKind::Commit, &commit1_id)
        .unwrap();
    let file1_marker = cache
        .inner
        .scoped_path(&scope1, ObjectKind::File, &file1_id)
        .unwrap();
    let upstream1_dir = file1_path
        .ancestors()
        .nth(4)
        .expect("upstream dir")
        .to_path_buf();
    let scope1_dir = dir
        .path()
        .join("scopes")
        .join(&scope1.namespace_hex)
        .join(scope1.scope_hex());
    let ns1_dir = dir.path().join("scopes").join(&scope1.namespace_hex);

    // Scope 2: `file2_evict` is evicted (with an active `.tmp*` file left in its `<p2>` dir),
    // while `file2_keep` survives as a non-empty sibling.
    let scope2 = CacheScope::new("http://127.0.0.1:8082", "proj-partial");
    let file2_evict = Bytes::from(vec![0x33; 1000]);
    let file2_evict_id = git_blob_id(&file2_evict);
    let file2_keep = Bytes::from(vec![0x44; 200]);
    let file2_keep_id = git_blob_id(&file2_keep);
    cache.put_write_through(&scope2, ObjectKind::File, &file2_evict_id, file2_evict);
    cache.put_write_through(&scope2, ObjectKind::File, &file2_keep_id, file2_keep);

    let file2_evict_path = cache
        .object_path(&scope2, ObjectKind::File, &file2_evict_id)
        .unwrap();
    let file2_keep_path = cache
        .object_path(&scope2, ObjectKind::File, &file2_keep_id)
        .unwrap();
    let file2_evict_marker = cache
        .inner
        .scoped_path(&scope2, ObjectKind::File, &file2_evict_id)
        .unwrap();
    let file2_keep_marker = cache
        .inner
        .scoped_path(&scope2, ObjectKind::File, &file2_keep_id)
        .unwrap();
    assert_ne!(
        file2_evict_path.parent(),
        file2_keep_path.parent(),
        "test blobs should land in distinct shard directories"
    );

    let active_tmp = file2_evict_path
        .parent()
        .unwrap()
        .join(".tmp.99999.1.active");
    fs::write(&active_tmp, b"in-flight").unwrap();

    // Age the 3 objects we want evicted so `file2_keep` (200B, newest) survives a 250B budget
    // (low watermark = 212B).
    let old = SystemTime::now() - Duration::from_secs(600);
    for p in [&file1_path, &commit1_path, &file2_evict_path] {
        fs::File::options()
            .write(true)
            .open(p)
            .unwrap()
            .set_modified(old)
            .unwrap();
    }

    let stats = cache.evict_l2_to_budget(250).unwrap();
    assert_eq!(stats.evicted_objects, 3);
    assert_eq!(stats.orphaned_markers_removed, 2);

    // Scope 1's entire object and scope directory chains must be gone.
    assert!(!file1_path.exists());
    assert!(!commit1_path.exists());
    assert!(!file1_marker.exists());
    assert!(
        !upstream1_dir.exists(),
        "empty objects/<upstream_hex> tree must be pruned"
    );
    assert!(
        !scope1_dir.exists(),
        "empty scopes/<namespace_hex>/<scope_hex> tree must be pruned"
    );
    assert!(
        !ns1_dir.exists(),
        "empty scopes/<namespace_hex> tree must be pruned"
    );

    // Scope 2: evicted marker shard dir is gone, while surviving sibling and `.tmp*` shard stay.
    assert!(!file2_evict_path.exists());
    assert!(!file2_evict_marker.exists());
    assert!(
        !file2_evict_marker.parent().unwrap().exists(),
        "empty pruned marker shard dir must be removed"
    );
    assert!(
        active_tmp.exists() && file2_evict_path.parent().unwrap().exists(),
        "shard dir with active .tmp* file must stay intact"
    );
    assert!(
        file2_keep_path.exists() && file2_keep_marker.exists(),
        "surviving sibling object and marker must stay intact"
    );

    // Top-level cache roots must never be removed.
    assert!(dir.path().join("objects").is_dir());
    assert!(dir.path().join("scopes").is_dir());
    assert!(dir.path().join("staging").is_dir());
}

#[test]
fn evict_l2_under_budget_cleans_preexisting_empty_dirs_and_discarded_entries() {
    let dir = tempfile::tempdir().unwrap();
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 0).unwrap();
    let scope_live = CacheScope::new("http://127.0.0.1:8080", "proj-live");

    let live_blob = Bytes::from_static(b"live-blob-content");
    let live_id = git_blob_id(&live_blob);
    cache.put_write_through(&scope_live, ObjectKind::File, &live_id, live_blob.clone());
    let live_path = cache
        .object_path(&scope_live, ObjectKind::File, &live_id)
        .unwrap();
    let live_marker = cache
        .inner
        .scoped_path(&scope_live, ObjectKind::File, &live_id)
        .unwrap();

    // Corrupt a second blob on disk and read it so `discard_invalid_l2_entry` leaves an empty `<p2>`.
    let bad_blob = Bytes::from_static(b"will-be-corrupted");
    let bad_id = git_blob_id(&bad_blob);
    cache.put_write_through(&scope_live, ObjectKind::File, &bad_id, bad_blob);
    let bad_path = cache
        .object_path(&scope_live, ObjectKind::File, &bad_id)
        .unwrap();
    fs::write(&bad_path, b"tampered-bytes").unwrap();
    assert_eq!(
        cache.lookup_cached(&scope_live, ObjectKind::File, &bad_id),
        None
    );
    assert!(!bad_path.exists());
    let discarded_p2 = bad_path.parent().unwrap().to_path_buf();
    assert!(discarded_p2.is_dir());

    // Plant pre-existing empty directories at every nesting level under `objects/` and `scopes/`.
    let objects_dir = dir.path().join("objects");
    let scopes_dir = dir.path().join("scopes");
    let preexisting_empty = [
        objects_dir
            .join("dead01")
            .join("blobs")
            .join("aa")
            .join("bb"),
        objects_dir.join("dead02").join("trees").join("cc"),
        objects_dir.join("dead03").join("symlinks"),
        objects_dir.join("dead04"),
        scopes_dir
            .join("ns01")
            .join("scope01")
            .join("commits")
            .join("dd")
            .join("ee"),
        scopes_dir
            .join("ns02")
            .join("scope02")
            .join("views")
            .join("ff"),
        scopes_dir.join("ns03").join("scope03").join("ops"),
        scopes_dir.join("ns04").join("scope04"),
        scopes_dir.join("ns05"),
    ];
    for p in &preexisting_empty {
        fs::create_dir_all(p).unwrap();
    }

    // Plant a directory holding only an active `.tmp*` file: must be treated as non-empty.
    let tmp_only_dir = objects_dir
        .join("active01")
        .join("blobs")
        .join("11")
        .join("22");
    fs::create_dir_all(&tmp_only_dir).unwrap();
    let tmp_only_file = tmp_only_dir.join(".tmp.12345.1.active");
    fs::write(&tmp_only_file, b"partial").unwrap();

    // Under-budget sweep evicts zero objects, removes the orphaned marker for `bad_id`, and
    // cleans all pre-existing empty directory trees without disturbing populated or `.tmp*` dirs.
    let stats = cache.evict_l2_to_budget(1024 * 1024).unwrap();
    assert_eq!(stats.evicted_objects, 0);
    assert_eq!(stats.orphaned_markers_removed, 1);

    assert!(
        !discarded_p2.exists(),
        "empty dir left by discard_invalid_l2_entry must be pruned"
    );
    for root in [
        objects_dir.join("dead01"),
        objects_dir.join("dead02"),
        objects_dir.join("dead03"),
        objects_dir.join("dead04"),
        scopes_dir.join("ns01"),
        scopes_dir.join("ns02"),
        scopes_dir.join("ns03"),
        scopes_dir.join("ns04"),
        scopes_dir.join("ns05"),
    ] {
        assert!(
            !root.exists(),
            "pre-existing empty tree {} must be pruned",
            root.display()
        );
    }
    assert!(tmp_only_file.exists() && tmp_only_dir.is_dir());
    assert!(live_path.exists() && live_marker.exists());
    assert_eq!(
        cache.lookup_cached(&scope_live, ObjectKind::File, &live_id),
        Some(live_blob)
    );
    assert!(objects_dir.is_dir());
    assert!(scopes_dir.is_dir());
    assert!(dir.path().join("staging").is_dir());
}

#[test]
fn concurrent_writers_racing_with_empty_dir_pruning_suffer_zero_errors() {
    use std::sync::Barrier;
    use std::sync::atomic::AtomicBool;

    let dir = tempfile::tempdir().unwrap();
    let cache = TwoTierCache::new(dir.path().to_path_buf(), 0).unwrap();

    let scope_seed = CacheScope::new("http://127.0.0.1:8080", "proj-race-seed");
    let scope_w1 = CacheScope::new("http://127.0.0.1:8080", "proj-race-w1");
    let scope_w2 = CacheScope::new("http://127.0.0.1:8080", "proj-race-w2");
    let scope_orphan = CacheScope::new("http://127.0.0.1:8080", "proj-race-orphan");

    let blobs_w1: Vec<(Vec<u8>, Bytes)> = (0u8..40)
        .map(|i| {
            let payload = Bytes::from(vec![i.wrapping_add(1); 128]);
            (git_blob_id(&payload), payload)
        })
        .collect();
    let blobs_w2: Vec<(Vec<u8>, Bytes)> = (40u8..80)
        .map(|i| {
            let payload = Bytes::from(vec![i.wrapping_add(1); 128]);
            (git_blob_id(&payload), payload)
        })
        .collect();

    // Seed shared objects for `blobs_w2` so `scope_w2` markers are never orphans while racing.
    for (id, payload) in &blobs_w2 {
        cache.put_write_through(&scope_seed, ObjectKind::File, id, payload.clone());
    }
    // Pre-create empty shard dirs at the exact destinations writers will populate, plus orphaned
    // markers in `scope_orphan`, so the evictor actively prunes the same trees concurrently.
    for (id, _) in &blobs_w1 {
        create_dir_all_private(
            cache
                .object_path(&scope_w1, ObjectKind::File, id)
                .unwrap()
                .parent()
                .unwrap(),
        )
        .unwrap();
        create_dir_all_private(
            cache
                .inner
                .scoped_path(&scope_w1, ObjectKind::File, id)
                .unwrap()
                .parent()
                .unwrap(),
        )
        .unwrap();
    }
    for (id, _) in &blobs_w2 {
        create_dir_all_private(
            cache
                .inner
                .scoped_path(&scope_w2, ObjectKind::File, id)
                .unwrap()
                .parent()
                .unwrap(),
        )
        .unwrap();
    }
    for i in 0u8..32 {
        let orphan_id = vec![0xf0, i, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06];
        cache.authorize_scope(&scope_orphan, ObjectKind::Tree, &orphan_id);
    }

    let barrier = Arc::new(Barrier::new(3));
    let writers_done = Arc::new(AtomicBool::new(false));
    let sweeps = Arc::new(AtomicUsize::new(0));

    let t_evict = std::thread::spawn({
        let cache = cache.clone();
        let barrier = Arc::clone(&barrier);
        let writers_done = Arc::clone(&writers_done);
        let sweeps = Arc::clone(&sweeps);
        move || {
            barrier.wait();
            while !writers_done.load(Ordering::Acquire) {
                cache.evict_l2_to_budget(10 * 1024 * 1024).unwrap();
                sweeps.fetch_add(1, Ordering::Relaxed);
            }
            cache.evict_l2_to_budget(10 * 1024 * 1024).unwrap();
            sweeps.fetch_add(1, Ordering::Relaxed);
        }
    });

    let t_w1 = std::thread::spawn({
        let cache = cache.clone();
        let scope_w1 = scope_w1.clone();
        let blobs_w1 = blobs_w1.clone();
        let barrier = Arc::clone(&barrier);
        move || {
            barrier.wait();
            for (id, payload) in &blobs_w1 {
                cache.put_write_through(&scope_w1, ObjectKind::File, id, payload.clone());
            }
        }
    });

    let t_w2 = std::thread::spawn({
        let cache = cache.clone();
        let scope_w2 = scope_w2.clone();
        let blobs_w2 = blobs_w2.clone();
        let barrier = Arc::clone(&barrier);
        move || {
            barrier.wait();
            for (id, _) in &blobs_w2 {
                cache.authorize_scope(&scope_w2, ObjectKind::File, id);
            }
        }
    });

    t_w1.join().unwrap();
    t_w2.join().unwrap();
    writers_done.store(true, Ordering::Release);
    t_evict.join().unwrap();

    assert!(sweeps.load(Ordering::Relaxed) >= 1);
    assert_eq!(
        cache.stats().l2_write_errors,
        0,
        "concurrent empty-dir pruning must not cause L2 write errors"
    );
    assert!(
        !dir.path()
            .join("scopes")
            .join(&scope_orphan.namespace_hex)
            .exists(),
        "orphaned scope directory tree must be pruned"
    );

    // Reopen with a cold in-memory `authorized` map to confirm every object and marker persisted.
    let restarted = TwoTierCache::new(dir.path().to_path_buf(), 0).unwrap();
    for (id, payload) in &blobs_w1 {
        assert_eq!(
            restarted.lookup_cached(&scope_w1, ObjectKind::File, id),
            Some(payload.clone()),
            "write-through blob must remain readable after concurrent pruning"
        );
    }
    for (id, payload) in &blobs_w2 {
        assert_eq!(
            restarted.lookup_cached(&scope_w2, ObjectKind::File, id),
            Some(payload.clone()),
            "authorized marker must remain persisted after concurrent pruning"
        );
    }
}

#[cfg(unix)]
#[test]
fn evict_l2_never_traverses_or_deletes_through_symlinks() {
    use std::collections::HashSet;
    use std::os::unix::fs::symlink;

    use super::super::eviction::prune_empty_dirs;

    let dir = tempfile::tempdir().unwrap();
    let hex_file = "ccdd00112233445566778899aabbccddeeff0011";
    let hex_marker = "eeff00112233445566778899aabbccddeeff0011";

    // Case 1: Symlink at `<cache_dir>/objects` pointing to an external directory with both empty
    // subdirs and a large file.
    let victim_objects = dir.path().join("victim_objects");
    let victim_obj_empty_upstream = victim_objects.join("empty_upstream");
    let victim_obj_empty_p2 = victim_objects
        .join("up11")
        .join("blobs")
        .join("aa")
        .join("bb");
    let victim_obj_file = victim_objects
        .join("up11")
        .join("blobs")
        .join("cc")
        .join("dd")
        .join(hex_file);
    fs::create_dir_all(&victim_obj_empty_upstream).unwrap();
    fs::create_dir_all(&victim_obj_empty_p2).unwrap();
    fs::create_dir_all(victim_obj_file.parent().unwrap()).unwrap();
    fs::write(&victim_obj_file, vec![0xaa; 2000]).unwrap();

    let cache1_dir = dir.path().join("cache_symlink_objects");
    let cache1 = TwoTierCache::new(cache1_dir.clone(), 0).unwrap();
    let cache1_objects = cache1_dir.join("objects");
    fs::remove_dir(&cache1_objects).unwrap();
    symlink(&victim_objects, &cache1_objects).unwrap();

    for budget in [1024 * 1024, 100] {
        let stats = cache1.evict_l2_to_budget(budget).unwrap();
        assert_eq!(stats.evicted_objects, 0);
        assert!(
            fs::symlink_metadata(&cache1_objects)
                .unwrap()
                .file_type()
                .is_symlink(),
            "objects symlink itself must remain untouched"
        );
        assert!(victim_obj_empty_upstream.is_dir());
        assert!(victim_obj_empty_p2.is_dir());
        assert!(victim_obj_file.is_file());
    }

    // Case 2: Symlink at `<cache_dir>/scopes` pointing to an external directory with empty
    // subdirs, a scoped file, and an orphaned-looking auth marker.
    let victim_scopes = dir.path().join("victim_scopes");
    let victim_scope_empty = victim_scopes.join("empty_ns");
    let victim_scope_empty_p2 = victim_scopes
        .join("ns11")
        .join("sc11")
        .join("commits")
        .join("aa")
        .join("bb");
    let victim_scope_file = victim_scopes
        .join("ns11")
        .join("sc11")
        .join("commits")
        .join("cc")
        .join("dd")
        .join(hex_file);
    let victim_scope_marker = victim_scopes
        .join("ns11")
        .join("sc11")
        .join("blobs")
        .join("ee")
        .join("ff")
        .join(hex_marker);
    fs::create_dir_all(&victim_scope_empty).unwrap();
    fs::create_dir_all(&victim_scope_empty_p2).unwrap();
    fs::create_dir_all(victim_scope_file.parent().unwrap()).unwrap();
    fs::create_dir_all(victim_scope_marker.parent().unwrap()).unwrap();
    fs::write(&victim_scope_file, vec![0xbb; 2000]).unwrap();
    fs::write(&victim_scope_marker, b"").unwrap();

    let cache2_dir = dir.path().join("cache_symlink_scopes");
    let cache2 = TwoTierCache::new(cache2_dir.clone(), 0).unwrap();
    let cache2_scopes = cache2_dir.join("scopes");
    fs::remove_dir(&cache2_scopes).unwrap();
    symlink(&victim_scopes, &cache2_scopes).unwrap();

    for budget in [1024 * 1024, 100] {
        let stats = cache2.evict_l2_to_budget(budget).unwrap();
        assert_eq!(stats.evicted_objects, 0);
        assert_eq!(stats.orphaned_markers_removed, 0);
        assert!(
            fs::symlink_metadata(&cache2_scopes)
                .unwrap()
                .file_type()
                .is_symlink(),
            "scopes symlink itself must remain untouched"
        );
        assert!(victim_scope_empty.is_dir());
        assert!(victim_scope_empty_p2.is_dir());
        assert!(victim_scope_file.is_file());
        assert!(victim_scope_marker.is_file());
    }

    // Case 3: Symlink at an intermediate shard directory `objects/<upstream>/blobs/<p1>`.
    let cache3_dir = dir.path().join("cache_symlink_shard");
    let cache3 = TwoTierCache::new(cache3_dir.clone(), 0).unwrap();
    let scope3 = CacheScope::new("http://127.0.0.1:8080", "proj-symlink-shard");
    let real_blob = Bytes::from(vec![0x55; 1000]);
    let real_id = git_blob_id(&real_blob);
    cache3.put_write_through(&scope3, ObjectKind::File, &real_id, real_blob);
    let real_path = cache3
        .object_path(&scope3, ObjectKind::File, &real_id)
        .unwrap();
    let real_p1_dir = real_path.parent().unwrap().parent().unwrap();
    let blobs_dir = real_p1_dir.parent().unwrap();
    let link_p1_name = if real_p1_dir.file_name().and_then(|n| n.to_str()) == Some("ff") {
        "fe"
    } else {
        "ff"
    };
    let victim_p1 = dir.path().join("victim_p1");
    let victim_p2_empty = victim_p1.join("00");
    let victim_p2_file = victim_p1.join("11").join(hex_file);
    fs::create_dir_all(&victim_p2_empty).unwrap();
    fs::create_dir_all(victim_p2_file.parent().unwrap()).unwrap();
    fs::write(&victim_p2_file, vec![0xcc; 2000]).unwrap();

    let shard_link = blobs_dir.join(link_p1_name);
    symlink(&victim_p1, &shard_link).unwrap();

    let under = cache3.evict_l2_to_budget(1024 * 1024).unwrap();
    assert_eq!(under.evicted_objects, 0);
    assert!(
        fs::symlink_metadata(&shard_link)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert!(victim_p2_empty.is_dir());
    assert!(victim_p2_file.is_file());

    let over = cache3.evict_l2_to_budget(100).unwrap();
    assert_eq!(over.evicted_objects, 1);
    assert!(!real_path.exists());
    assert!(!real_p1_dir.exists());
    assert!(
        fs::symlink_metadata(&shard_link)
            .unwrap()
            .file_type()
            .is_symlink(),
        "intermediate shard symlink must remain untouched after over-budget eviction"
    );
    assert!(victim_p2_empty.is_dir());
    assert!(victim_p2_file.is_file());

    // Directly exercise `prune_empty_dirs` as if a symlink were swapped in after the walk:
    // both an intermediate symlink and a leaf symlink must abort pruning without touching targets.
    let mut swapped_candidates = HashSet::new();
    swapped_candidates.insert(shard_link.join("00"));
    swapped_candidates.insert(shard_link.clone());
    prune_empty_dirs(
        &cache3.inner.scope_io_lock,
        &cache3_dir,
        swapped_candidates,
        &cache3_dir.join("objects"),
        &cache3_dir.join("scopes"),
        &|| false,
    );
    assert!(
        fs::symlink_metadata(&shard_link)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert!(victim_p2_empty.is_dir());
    assert!(victim_p2_file.is_file());
}

#[tokio::test]
async fn ram_only_cache_serves_l1_isolates_scopes_coalesces_singleflight_and_skips_disk_io() {
    use super::{tree_payload, view_payload};

    let cache = TwoTierCache::new_ram_only(16 * 1024 * 1024);
    assert!(cache.is_ram_only());
    assert!(cache.cache_dir().is_none());
    assert!(cache.staging_dir().is_none());
    assert_eq!(cache.max_l2_object_bytes(), 0);

    let scope_a = CacheScope::new_with_auth("http://127.0.0.1:8080", "repo-a", Some("Bearer tokA"));
    let scope_b = CacheScope::new_with_auth("http://127.0.0.1:8080", "repo-a", Some("Bearer tokB"));
    let scope_other_repo =
        CacheScope::new_with_auth("http://127.0.0.1:8080", "repo-b", Some("Bearer tokA"));

    let blob = Bytes::from_static(b"ram-only-file-payload");
    let blob_id = git_blob_id(&blob);
    assert!(
        cache
            .object_path(&scope_a, ObjectKind::File, &blob_id)
            .is_none()
    );

    // Write-through populates L1 RAM and authorizes only `scope_a`.
    assert!(
        cache
            .put_write_through_async(
                scope_a.clone(),
                ObjectKind::File,
                blob_id.clone(),
                blob.clone()
            )
            .await
    );
    assert!(cache.is_authorized(&scope_a, ObjectKind::File, &blob_id));
    assert!(!cache.is_authorized(&scope_b, ObjectKind::File, &blob_id));
    assert!(!cache.is_authorized(&scope_other_repo, ObjectKind::File, &blob_id));

    assert_eq!(cache.blob_size(&scope_a, &blob_id), Some(blob.len() as u64));
    assert_eq!(cache.blob_size(&scope_b, &blob_id), None);
    assert_eq!(
        cache
            .blob_sizes_async(scope_a.clone(), vec![blob_id.clone()])
            .await,
        vec![Some(blob.len() as u64)]
    );
    assert_eq!(
        cache
            .blob_sizes_async(scope_b.clone(), vec![blob_id.clone()])
            .await,
        vec![None]
    );

    assert_eq!(
        cache.lookup_cached(&scope_a, ObjectKind::File, &blob_id),
        Some(blob.clone())
    );
    assert_eq!(
        cache.lookup_cached(&scope_b, ObjectKind::File, &blob_id),
        None
    );

    // Ranged reads hit L1 for `scope_a` and miss for unauthorized `scope_b`.
    let rx = cache
        .read_cached_file_range(&scope_a, &blob_id, 4, 4)
        .await
        .unwrap()
        .expect("authorized RAM-only scope must hit L1");
    let slice: Vec<u8> = collect_range_chunks(rx)
        .await
        .unwrap()
        .into_iter()
        .flatten()
        .collect();
    assert_eq!(slice, b"only");
    assert!(
        cache
            .read_cached_file_range(&scope_b, &blob_id, 0, 0)
            .await
            .unwrap()
            .is_none(),
        "unauthorized scope must miss ranged reads in RAM-only mode"
    );

    // Explicitly authorizing `scope_b` allows it to share the deduplicated L1 payload in RAM.
    cache.authorize_scope(&scope_b, ObjectKind::File, &blob_id);
    assert!(cache.is_authorized(&scope_b, ObjectKind::File, &blob_id));
    assert_eq!(
        cache.lookup_cached(&scope_b, ObjectKind::File, &blob_id),
        Some(blob.clone())
    );

    // Scoped kinds (`View`) remain strictly partitioned per scope in L1 RAM.
    let view_id = vec![0x33; 20];
    let view_a = view_payload(0xaa);
    let view_b = view_payload(0xbb);
    cache.put_write_through(&scope_a, ObjectKind::View, &view_id, view_a.clone());
    cache.put_write_through(&scope_b, ObjectKind::View, &view_id, view_b.clone());
    assert_eq!(
        cache.lookup_cached(&scope_a, ObjectKind::View, &view_id),
        Some(view_a)
    );
    assert_eq!(
        cache.lookup_cached(&scope_b, ObjectKind::View, &view_id),
        Some(view_b)
    );

    // Singleflight coalesces concurrent cold misses in RAM-only mode without coalescing across scopes.
    let tree_id = vec![0x77; 20];
    let expected_tree = tree_payload(&tree_id, "main.rs");
    let fetch_calls = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());

    let c1 = cache.clone();
    let s1 = scope_a.clone();
    let id1 = tree_id.clone();
    let t1 = expected_tree.clone();
    let calls1 = Arc::clone(&fetch_calls);
    let entered1 = Arc::clone(&entered);
    let release1 = Arc::clone(&release);
    let leader = tokio::spawn(async move {
        c1.get_or_fetch(&s1, ObjectKind::Tree, &id1, || async move {
            calls1.fetch_add(1, Ordering::SeqCst);
            entered1.notify_one();
            release1.notified().await;
            Ok(t1)
        })
        .await
    });

    entered.notified().await;
    let c2 = cache.clone();
    let s2 = scope_a.clone();
    let id2 = tree_id.clone();
    let calls2 = Arc::clone(&fetch_calls);
    let waiter = tokio::spawn(async move {
        c2.get_or_fetch(&s2, ObjectKind::Tree, &id2, || async move {
            calls2.fetch_add(1, Ordering::SeqCst);
            Ok(Bytes::from_static(b"should-not-run"))
        })
        .await
    });

    while cache.stats().singleflight_coalesced < 1 {
        tokio::task::yield_now().await;
    }
    release.notify_one();
    assert_eq!(leader.await.unwrap().unwrap(), expected_tree);
    assert_eq!(waiter.await.unwrap().unwrap(), expected_tree);
    assert_eq!(fetch_calls.load(Ordering::SeqCst), 1);

    // Read and write spoolers populate L1 for blobs <= MAX_L1_OBJECT_BYTES and cleanly pass
    // through blobs > MAX_L1_OBJECT_BYTES with zero L2 write errors.
    let small_stream = Bytes::from(vec![0x5a; 128 * 1024]);
    let small_stream_id = git_blob_id(&small_stream);
    let mut write_spooler = cache.new_write_blob_spooler(Some(small_stream.len() as u64));
    for chunk in small_stream.chunks(CACHE_STREAM_CHUNK_BYTES) {
        write_spooler.write_chunk(chunk).await;
    }
    assert!(
        write_spooler
            .commit(scope_a.clone(), small_stream_id.clone(), true)
            .await
    );
    assert_eq!(
        cache.lookup_cached(&scope_a, ObjectKind::File, &small_stream_id),
        Some(small_stream)
    );

    let oversized = vec![0x9c; MAX_L1_OBJECT_BYTES + CACHE_STREAM_CHUNK_BYTES];
    let oversized_id = git_blob_id(&oversized);
    let mut read_spooler = cache.new_read_blob_spooler();
    for chunk in oversized.chunks(CACHE_STREAM_CHUNK_BYTES) {
        read_spooler.write_chunk(chunk).await;
    }
    assert!(
        !read_spooler
            .commit(scope_a.clone(), oversized_id.clone(), false)
            .await
    );
    assert!(!cache.is_authorized(&scope_a, ObjectKind::File, &oversized_id));

    let mut oversized_write_spooler = cache.new_write_blob_spooler(Some(oversized.len() as u64));
    for chunk in oversized.chunks(CACHE_STREAM_CHUNK_BYTES) {
        oversized_write_spooler.write_chunk(chunk).await;
    }
    assert!(
        !oversized_write_spooler
            .commit(scope_a.clone(), oversized_id.clone(), true)
            .await
    );
    assert!(!cache.is_authorized(&scope_a, ObjectKind::File, &oversized_id));

    // L2 eviction and background task spawning are no-ops in RAM-only mode.
    assert_eq!(
        cache.evict_l2_to_budget(1024).unwrap(),
        EvictionStats::default()
    );
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    assert!(
        cache
            .spawn_l2_eviction_task(1024 * 1024, shutdown_rx, || {})
            .is_none()
    );

    // Purging a namespace in RAM-only mode evicts scoped L1 entries and auth grants across all
    // credential variants without touching disk, while preserving unrelated namespaces.
    let other_view = view_payload(0xcc);
    cache.put_write_through(
        &scope_other_repo,
        ObjectKind::View,
        &view_id,
        other_view.clone(),
    );
    cache.authorize_scope(&scope_other_repo, ObjectKind::File, &blob_id);
    let purge_guard = cache.begin_pending_purge("http://127.0.0.1:8080", "repo-a");
    assert!(cache.is_pending_purge_hex(scope_a.namespace_hex()));
    assert!(!cache.is_authorized(&scope_a, ObjectKind::File, &blob_id));
    assert!(!cache.is_authorized(&scope_b, ObjectKind::File, &blob_id));
    assert_eq!(
        cache.lookup_cached(&scope_a, ObjectKind::View, &view_id),
        None
    );
    assert_eq!(
        cache.lookup_cached(&scope_b, ObjectKind::View, &view_id),
        None
    );
    cache
        .purge_namespace_with_guard("http://127.0.0.1:8080", "repo-a", purge_guard)
        .await;
    assert!(!cache.is_pending_purge_hex(scope_a.namespace_hex()));
    assert_eq!(
        cache.lookup_cached(&scope_a, ObjectKind::File, &blob_id),
        None
    );
    assert_eq!(
        cache.lookup_cached(&scope_b, ObjectKind::File, &blob_id),
        None
    );
    assert_eq!(
        cache.lookup_cached(&scope_other_repo, ObjectKind::View, &view_id),
        Some(other_view)
    );
    assert_eq!(
        cache.lookup_cached(&scope_other_repo, ObjectKind::File, &blob_id),
        Some(blob)
    );

    let stats = cache.stats();
    assert!(stats.l1_hits >= 5, "expected L1 hits, got {stats:?}");
    assert_eq!(stats.l2_hits, 0);
    assert_eq!(stats.l2_write_errors, 0);
    assert_eq!(stats.l2_evicted_objects, 0);
}

#[tokio::test]
async fn ram_only_zero_budget_never_caches_or_authorizes() {
    use super::tree_payload;

    let cache = TwoTierCache::new_ram_only(0);
    assert!(cache.is_ram_only());
    assert!(cache.cache_dir().is_none());
    assert!(cache.staging_dir().is_none());
    assert_eq!(cache.max_l1_object_bytes(), 0);
    assert_eq!(cache.max_l2_object_bytes(), 0);

    let scope = CacheScope::new("http://127.0.0.1:8080", "proj-ram-zero");
    let blob = Bytes::from_static(b"never-cached");
    let blob_id = git_blob_id(&blob);
    let empty_id = git_blob_id(b"");

    assert!(
        !cache
            .put_write_through_async(
                scope.clone(),
                ObjectKind::File,
                blob_id.clone(),
                blob.clone()
            )
            .await
    );
    assert!(
        !cache
            .put_write_through_async(
                scope.clone(),
                ObjectKind::File,
                empty_id.clone(),
                Bytes::new()
            )
            .await
    );
    assert!(!cache.is_authorized(&scope, ObjectKind::File, &blob_id));
    assert!(!cache.is_authorized(&scope, ObjectKind::File, &empty_id));
    assert_eq!(
        cache.lookup_cached(&scope, ObjectKind::File, &blob_id),
        None
    );
    assert_eq!(cache.blob_size(&scope, &blob_id), None);
    assert!(
        cache
            .read_cached_file_range(&scope, &blob_id, 0, 0)
            .await
            .unwrap()
            .is_none()
    );

    // Spoolers start disabled and never cache or authorize under zero L1 + zero L2 budgets.
    let mut read_spooler = cache.new_read_blob_spooler();
    read_spooler.write_chunk(&blob).await;
    assert!(
        !read_spooler
            .commit(scope.clone(), blob_id.clone(), false)
            .await
    );

    let mut write_spooler_none = cache.new_write_blob_spooler(None);
    write_spooler_none.write_chunk(&blob).await;
    assert!(
        !write_spooler_none
            .commit(scope.clone(), blob_id.clone(), true)
            .await
    );

    let mut write_spooler_empty = cache.new_write_blob_spooler(Some(0));
    write_spooler_empty.write_chunk(b"").await;
    assert!(
        !write_spooler_empty
            .commit(scope.clone(), empty_id.clone(), true)
            .await
    );

    // `get_or_fetch` calls upstream on every lookup without populating L1.
    let tree_id = vec![0x99; 20];
    let tree = tree_payload(&tree_id, "uncached.rs");
    let fetch_calls = Arc::new(AtomicUsize::new(0));
    for expected in [1usize, 2usize] {
        let calls = Arc::clone(&fetch_calls);
        let payload = tree.clone();
        let got = cache
            .get_or_fetch(&scope, ObjectKind::Tree, &tree_id, || async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(payload)
            })
            .await
            .unwrap();
        assert_eq!(got, tree);
        assert_eq!(fetch_calls.load(Ordering::SeqCst), expected);
    }

    assert_eq!(
        cache.evict_l2_to_budget(1024).unwrap(),
        EvictionStats::default()
    );
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    assert!(
        cache
            .spawn_l2_eviction_task(1024, shutdown_rx, || {})
            .is_none()
    );

    let stats = cache.stats();
    assert_eq!(stats.l1_hits, 0);
    assert_eq!(stats.l2_hits, 0);
    assert_eq!(stats.misses, 2);
    assert_eq!(stats.write_through_objects, 0);
    assert_eq!(stats.l1_entries, 0);
    assert_eq!(stats.l1_bytes, 0);
    assert_eq!(stats.l2_write_errors, 0);
}

#[tokio::test]
async fn ram_only_write_spooler_handles_empty_blob_and_unknown_size_exceeding_small_l1_budget() {
    let l1_budget = 128 * 1024;
    assert!(l1_budget < MAX_L1_OBJECT_BYTES);
    let cache = TwoTierCache::new_ram_only(l1_budget);
    assert_eq!(cache.max_l1_object_bytes(), l1_budget);
    assert_eq!(cache.max_l2_object_bytes(), 0);

    let scope_a = CacheScope::new("http://127.0.0.1:8080", "proj-a");
    let scope_b = CacheScope::new("http://127.0.0.1:8080", "proj-b");

    // 0-byte empty blob write-through via unknown-size spooler populates L1 and isolates scopes.
    let empty_id = git_blob_id(b"");
    let mut empty_spooler = cache.new_write_blob_spooler(None);
    empty_spooler.write_chunk(b"").await;
    assert!(
        empty_spooler
            .commit(scope_a.clone(), empty_id.clone(), true)
            .await
    );
    assert!(cache.is_authorized(&scope_a, ObjectKind::File, &empty_id));
    assert!(!cache.is_authorized(&scope_b, ObjectKind::File, &empty_id));
    assert_eq!(cache.blob_size(&scope_a, &empty_id), Some(0));
    assert_eq!(cache.blob_size(&scope_b, &empty_id), None);
    assert_eq!(
        cache.lookup_cached(&scope_a, ObjectKind::File, &empty_id),
        Some(Bytes::new())
    );
    assert_eq!(
        cache.lookup_cached(&scope_b, ObjectKind::File, &empty_id),
        None
    );
    let empty_rx = cache
        .read_cached_file_range(&scope_a, &empty_id, 0, 0)
        .await
        .unwrap()
        .expect("0-byte blob must hit L1 ranged read");
    assert!(collect_range_chunks(empty_rx).await.unwrap().is_empty());

    // 0-byte empty blob with explicit `Some(0)` also succeeds for `scope_b`.
    let empty_declared = cache.new_write_blob_spooler(Some(0));
    assert!(
        empty_declared
            .commit(scope_b.clone(), empty_id.clone(), true)
            .await
    );
    assert_eq!(
        cache.lookup_cached(&scope_b, ObjectKind::File, &empty_id),
        Some(Bytes::new())
    );

    // Unknown-size blob within `l1_budget` caches cleanly in L1.
    let fits = Bytes::from(vec![0x33; 64 * 1024]);
    let fits_id = git_blob_id(&fits);
    let mut fits_spooler = cache.new_write_blob_spooler(None);
    for chunk in fits.chunks(32 * 1024) {
        fits_spooler.write_chunk(chunk).await;
    }
    assert!(
        fits_spooler
            .commit(scope_a.clone(), fits_id.clone(), true)
            .await
    );
    assert_eq!(
        cache.lookup_cached(&scope_a, ObjectKind::File, &fits_id),
        Some(fits.clone())
    );

    // Unknown-size blob exceeding `l1_budget` (yet `< MAX_L1_OBJECT_BYTES`) drops buffering
    // cleanly without evicting existing L1 entries or authorizing the scope.
    let exceeds_budget = vec![0x77; l1_budget + CACHE_STREAM_CHUNK_BYTES];
    assert!(exceeds_budget.len() < MAX_L1_OBJECT_BYTES);
    let exceeds_id = git_blob_id(&exceeds_budget);
    let mut over_spooler = cache.new_write_blob_spooler(None);
    for chunk in exceeds_budget.chunks(CACHE_STREAM_CHUNK_BYTES) {
        over_spooler.write_chunk(chunk).await;
    }
    assert!(
        !over_spooler
            .commit(scope_a.clone(), exceeds_id.clone(), true)
            .await
    );
    assert!(!cache.is_authorized(&scope_a, ObjectKind::File, &exceeds_id));
    assert_eq!(
        cache.lookup_cached(&scope_a, ObjectKind::File, &exceeds_id),
        None
    );

    // Payload matching raw `l1_budget` exceeds budget once key overhead is counted, so commit
    // rejects it cleanly without authorizing the scope.
    let exact_budget = vec![0x88; l1_budget];
    let exact_id = git_blob_id(&exact_budget);
    let mut exact_spooler = cache.new_write_blob_spooler(None);
    for chunk in exact_budget.chunks(CACHE_STREAM_CHUNK_BYTES) {
        exact_spooler.write_chunk(chunk).await;
    }
    assert!(
        !exact_spooler
            .commit(scope_a.clone(), exact_id.clone(), true)
            .await
    );
    assert!(!cache.is_authorized(&scope_a, ObjectKind::File, &exact_id));
    assert_eq!(
        cache.lookup_cached(&scope_a, ObjectKind::File, &exact_id),
        None
    );

    // Previously cached small entry remains intact in L1 with zero L2 errors.
    assert_eq!(
        cache.lookup_cached(&scope_a, ObjectKind::File, &fits_id),
        Some(fits)
    );
    assert_eq!(cache.stats().l2_write_errors, 0);
}

#[tokio::test]
async fn ram_only_authorized_lru_eviction_fails_closed_while_shared_object_remains_in_l1() {
    use super::super::l1::MAX_AUTHORIZED_CACHE_ENTRIES;

    let cache = TwoTierCache::new_ram_only(16 * 1024 * 1024);
    let scope_a = CacheScope::new("http://127.0.0.1:8080", "proj-auth-lru-a");
    let scope_b = CacheScope::new("http://127.0.0.1:8080", "proj-auth-lru-b");

    let blob = Bytes::from_static(b"shared-l1-object-surviving-auth-eviction");
    let blob_id = git_blob_id(&blob);
    assert!(
        cache
            .put_write_through_async(
                scope_a.clone(),
                ObjectKind::File,
                blob_id.clone(),
                blob.clone(),
            )
            .await
    );
    assert_eq!(
        cache.lookup_cached(&scope_a, ObjectKind::File, &blob_id),
        Some(blob.clone())
    );

    // Fill the bounded `authorized` LRU with distinct Tree authorizations so `(scope_a, File,
    // blob_id)` is evicted from `authorized` while the shared File entry stays resident in L1.
    let mut synthetic_id = [0u8; 20];
    for i in 0..MAX_AUTHORIZED_CACHE_ENTRIES {
        synthetic_id[..8].copy_from_slice(&(i as u64).to_be_bytes());
        cache.authorize_scope(&scope_a, ObjectKind::Tree, &synthetic_id);
    }

    let l1_key = super::super::CacheInner::l1_key(&scope_a, ObjectKind::File, &blob_id);
    assert_eq!(
        cache.inner.l1.lock().unwrap().peek_len(&l1_key),
        Some(blob.len() as u64),
        "shared payload must remain resident in L1 after authorized LRU eviction"
    );
    assert_eq!(cache.stats().l1_entries, 1);

    // Every read path must fail closed to a cache miss until the scope is re-authorized.
    assert!(!cache.is_authorized(&scope_a, ObjectKind::File, &blob_id));
    assert!(!cache.is_authorized(&scope_b, ObjectKind::File, &blob_id));
    assert_eq!(
        cache.lookup_cached(&scope_a, ObjectKind::File, &blob_id),
        None
    );
    assert_eq!(cache.blob_size(&scope_a, &blob_id), None);
    assert!(
        cache
            .read_cached_file_range(&scope_a, &blob_id, 0, 0)
            .await
            .unwrap()
            .is_none()
    );

    // Refetching via `get_or_fetch` calls upstream, re-authorizes `scope_a`, and restores L1 hits
    // while keeping `scope_b` isolated.
    let fetch_calls = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&fetch_calls);
    let blob_for_fetch = blob.clone();
    let fetched = cache
        .get_or_fetch(&scope_a, ObjectKind::File, &blob_id, || async move {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(blob_for_fetch)
        })
        .await
        .unwrap();
    assert_eq!(fetched, blob);
    assert_eq!(fetch_calls.load(Ordering::SeqCst), 1);
    assert!(cache.is_authorized(&scope_a, ObjectKind::File, &blob_id));
    assert!(!cache.is_authorized(&scope_b, ObjectKind::File, &blob_id));
    assert_eq!(
        cache.lookup_cached(&scope_a, ObjectKind::File, &blob_id),
        Some(blob)
    );
    assert_eq!(
        cache.lookup_cached(&scope_b, ObjectKind::File, &blob_id),
        None
    );
}
