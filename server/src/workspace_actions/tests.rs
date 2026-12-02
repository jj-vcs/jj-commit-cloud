// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use jj_server_common::v1::admin_server::Admin;
use jj_server_common::v1::workspaces_server::Workspaces;
use jj_server_common::v1::{
    Action, BookmarkSetAction, ChangeEntry, ChangeKind, CheckoutRequest, CloseWorkspaceRequest,
    CommitAction, DeleteRepositoryRequest, DescribeAction, GetStatsRequest, MergeAction,
    MirrorTreeRequest, NewAction, OpenWorkspaceRequest, OpenWorkspaceResponse, QueryRequest,
    RebaseAction, RegisterProjectRequest, RunActionsRequest, RunActionsResponse,
    WriteChangesRequest, action,
};
use tonic::{Code, Request};

use super::{JjServerWorkspacesService, WorkspacesConfig};
use crate::auth::{
    ACTOR_SUB_EXTERNAL_ID_KEY, ACTOR_UID_EXTERNAL_ID_KEY, AuthorizedStoreFactory, CallerIdentity,
    CallerKind,
};
use crate::hash_utils::verify_or_compute_git_commit_hash;
use crate::metrics::ServerMetrics;
use crate::store::{
    BlobStore, CompositeStore, MemoryBlobStore, MetadataStore, PostgresConnectConfig,
    PostgresMetadataStore, SqliteMetadataStore,
};

struct Harness {
    svc: JjServerWorkspacesService,
    store: Arc<CompositeStore>,
    _index_dir: tempfile::TempDir,
}

fn harness(store: Arc<CompositeStore>) -> Harness {
    let index_dir = tempfile::tempdir().unwrap();
    let config = WorkspacesConfig {
        index_dir: Some(index_dir.path().to_path_buf()),
        ..WorkspacesConfig::default()
    };
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone()),
        ServerMetrics::new(),
        config,
    );
    Harness {
        svc,
        store,
        _index_dir: index_dir,
    }
}

fn unique(prefix: &str) -> String {
    format!("{prefix}-{:08x}", rand::random::<u32>())
}

fn file(path: &str, content: &str, seq: i64) -> ChangeEntry {
    ChangeEntry {
        path: path.to_string(),
        kind: ChangeKind::File as i32,
        content: content.as_bytes().to_vec(),
        seq,
        ..Default::default()
    }
}

fn act(a: action::Action) -> Action {
    Action { action: Some(a) }
}

fn field<'a>(output: &'a str, prefix: &str) -> &'a str {
    output
        .lines()
        .find_map(|l| l.strip_prefix(prefix))
        .unwrap_or_else(|| panic!("missing {prefix:?} in:\n{output}"))
        .trim()
}

impl Harness {
    async fn open(&self, project: &str, repo: &str, base: &str) -> OpenWorkspaceResponse {
        self.svc
            .open_workspace(Request::new(OpenWorkspaceRequest {
                project_id: project.into(),
                repo_id: repo.into(),
                name: "main".into(),
                base_commit_id: base.into(),
            }))
            .await
            .unwrap()
            .into_inner()
    }

    async fn run(&self, ws: &str, min_seq: i64, actions: Vec<Action>) -> RunActionsResponse {
        self.run_req(Request::new(RunActionsRequest {
            workspace_id: ws.into(),
            min_seq,
            actions,
        }))
        .await
    }

    async fn run_req(&self, req: Request<RunActionsRequest>) -> RunActionsResponse {
        self.svc.run_actions(req).await.unwrap().into_inner()
    }

    async fn query(&self, ws: &str, min_seq: i64, command: &str, args: &[&str]) -> String {
        self.svc
            .query(Request::new(QueryRequest {
                workspace_id: ws.into(),
                min_seq,
                command: command.into(),
                args: args.iter().map(|s| s.to_string()).collect(),
                max_bytes: 0,
            }))
            .await
            .unwrap()
            .into_inner()
            .output
    }
}

async fn exercise_workspace_lifecycle(h: &Harness) {
    let project = unique("proj");
    let repo = unique("repo");
    let opened = h.open(&project, &repo, "").await;
    let ws = opened.workspace_id.clone();
    assert_eq!(ws, format!("{repo}/main"));
    assert_eq!(opened.tree_id, jj_server_common::EMPTY_TREE_ID_HEX);

    // Reopening without a base is idempotent.
    let reopened = h.open(&project, &repo, "").await;
    assert_eq!(reopened.wc_commit_id, opened.wc_commit_id);
    assert_eq!(reopened.operation_id, opened.operation_id);

    let status = h.query(&ws, 0, "status", &[]).await;
    assert!(status.contains("Working copy  (@) : "), "{status}");
    assert!(status.contains("Parent commit (@-): "), "{status}");

    let committed = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "first commit".into(),
                paths: vec![],
            }))],
        )
        .await;
    let first = committed.created_commit_id.clone();
    assert_eq!(first.len(), 40);
    assert!(committed.working_copy_changes.is_empty());
    assert!(committed.touched_commit_ids.contains(&first));

    let show = h.query(&ws, 0, "show", &["@-", "--summary"]).await;
    assert_eq!(field(&show, "Commit ID:"), first);
    assert_eq!(field(&show, "Parents:"), "0".repeat(40));
    assert!(show.contains("    first commit\n"), "{show}");
    let first_tree = field(&show, "Tree ID:").to_string();

    // Second commit described in place and sealed with `new`.
    let described = h
        .run(
            &ws,
            0,
            vec![
                act(action::Action::Describe(DescribeAction {
                    revision: "@".into(),
                    message: "second".into(),
                })),
                act(action::Action::New(NewAction::default())),
            ],
        )
        .await;
    assert!(!described.operation_id.is_empty());
    let log = h.query(&ws, 0, "log", &["--no-graph", "-r", "::@"]).await;
    let lines: Vec<&str> = log.lines().collect();
    assert_eq!(lines.len(), 4, "{log}");
    assert!(lines[0].ends_with("(no description set)"), "{log}");
    assert!(lines[1].ends_with(" second"), "{log}");
    assert!(lines[2].ends_with(" first commit"), "{log}");
    let op_log = h
        .query(&ws, 0, "op", &["log", "--no-graph", "-n", "3"])
        .await;
    assert!(op_log.contains("new empty commit"), "{op_log}");

    // Checkout of `first` returns its tree ID.
    let full = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            to_commit_id: first.clone(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(full.commit_id, first);
    assert_eq!(full.tree_id, first_tree);

    // Bookmark plus a merge of three sibling heads.
    h.run(
        &ws,
        0,
        vec![act(action::Action::BookmarkSet(BookmarkSetAction {
            name: "main".into(),
            revision: first.clone(),
            allow_backwards: false,
        }))],
    )
    .await;
    let mut sides = Vec::new();
    for i in 0..3 {
        let resp = h
            .run(
                &ws,
                0,
                vec![act(action::Action::New(NewAction {
                    parent_revisions: vec![first.clone()],
                    message: format!("side {i}"),
                    no_edit: true,
                }))],
            )
            .await;
        sides.push(resp.created_commit_id);
    }
    let merged = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: sides.clone(),
                message: "merge sides".into(),
                bookmark_name: "main".into(),
            }))],
        )
        .await;
    let merge_show = h.query(&ws, 0, "show", &["main", "--no-patch"]).await;
    assert_eq!(field(&merge_show, "Commit ID:"), merged.created_commit_id);
    assert_eq!(field(&merge_show, "Parents:"), sides.join(" "));
    assert_eq!(field(&merge_show, "Bookmarks:"), "main");

    let closed = h
        .svc
        .close_workspace(Request::new(CloseWorkspaceRequest {
            workspace_id: ws.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(closed.closed);
    let again = h
        .svc
        .close_workspace(Request::new(CloseWorkspaceRequest { workspace_id: ws }))
        .await
        .unwrap()
        .into_inner();
    assert!(!again.closed);
    assert_eq!(h.store.get_op_heads(&repo).await.unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workspace_lifecycle_on_memory_store() {
    exercise_workspace_lifecycle(&harness(Arc::new(CompositeStore::in_memory()))).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workspace_lifecycle_on_sqlite_store() {
    let dir = tempfile::tempdir().unwrap();
    let meta = SqliteMetadataStore::open(&dir.path().join("meta.db")).unwrap();
    let store = Arc::new(CompositeStore::new(
        Arc::new(meta),
        Arc::new(MemoryBlobStore::new()),
    ));
    exercise_workspace_lifecycle(&harness(store)).await;
}

async fn postgres_meta_or_skip(test_name: &str) -> Option<Arc<dyn MetadataStore>> {
    let require = std::env::var("JJ_SERVER_REQUIRE_POSTGRES")
        .ok()
        .is_some_and(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "yes" | "YES"));
    let url = std::env::var("POSTGRES_URL")
        .ok()
        .or_else(|| std::env::var("DATABASE_URL").ok())
        .filter(|s| !s.trim().is_empty());
    let Some(url) = url else {
        assert!(
            !require,
            "{test_name}: JJ_SERVER_REQUIRE_POSTGRES is set without POSTGRES_URL or DATABASE_URL"
        );
        eprintln!("skipping {test_name}: set POSTGRES_URL to run PostgreSQL tests");
        return None;
    };
    let cfg = PostgresConnectConfig {
        url,
        max_conns: 8,
        auto_migrate: true,
        tx_retries: Some(Arc::new(AtomicU64::new(0))),
        ..Default::default()
    };
    match PostgresMetadataStore::connect(&cfg).await {
        Ok(meta) => Some(Arc::new(meta)),
        Err(err) if require => panic!("{test_name}: PostgreSQL connect failed: {err}"),
        Err(err) => {
            eprintln!("skipping {test_name}: PostgreSQL not reachable: {err}");
            None
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workspace_lifecycle_on_postgres_store() {
    let Some(meta) = postgres_meta_or_skip("workspace_lifecycle_on_postgres_store").await else {
        return;
    };
    let store = Arc::new(CompositeStore::new(meta, Arc::new(MemoryBlobStore::new())));
    exercise_workspace_lifecycle(&harness(store)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn write_changes_and_nonzero_min_seq_return_unimplemented() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let ws = h
        .open(&unique("proj"), &unique("repo"), "")
        .await
        .workspace_id;
    let err = h
        .svc
        .write_changes(Request::new(WriteChangesRequest {
            workspace_id: ws.clone(),
            first_seq: 1,
            changes: vec![file("x.txt", "x\n", 1)],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unimplemented);

    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 1,
            actions: vec![],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unimplemented);

    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws,
            min_seq: 1,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unimplemented);
}

async fn assert_concurrent_open_converges(a: &Harness, b: &Harness) {
    for round in 0..3 {
        let project = unique("proj");
        let repo = unique("race");
        let (ra, rb) = tokio::join!(a.open(&project, &repo, ""), b.open(&project, &repo, ""));
        assert_eq!(ra.workspace_id, rb.workspace_id, "round {round}");
        assert_eq!(ra.wc_commit_id, rb.wc_commit_id, "round {round}");
        assert_eq!(ra.wc_change_id, rb.wc_change_id, "round {round}");
        assert_eq!(a.store.get_op_heads(&repo).await.unwrap().len(), 1);
        assert_eq!(b.store.get_op_heads(&repo).await.unwrap().len(), 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_open_on_two_sqlite_replicas_converges_to_one_op_head() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("shared.db");
    let blobs: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
    let replica = |blobs: Arc<dyn BlobStore>| {
        let meta = SqliteMetadataStore::open(&db).unwrap();
        harness(Arc::new(CompositeStore::new(Arc::new(meta), blobs)))
    };
    let a = replica(blobs.clone());
    let b = replica(blobs);
    assert_concurrent_open_converges(&a, &b).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_open_on_two_postgres_replicas_converges_to_one_op_head() {
    let test = "concurrent_open_on_two_postgres_replicas_converges_to_one_op_head";
    let (Some(meta_a), Some(meta_b)) = (
        postgres_meta_or_skip(test).await,
        postgres_meta_or_skip(test).await,
    ) else {
        return;
    };
    let blobs: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
    let a = harness(Arc::new(CompositeStore::new(meta_a, blobs.clone())));
    let b = harness(Arc::new(CompositeStore::new(meta_b, blobs)));
    assert_concurrent_open_converges(&a, &b).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commits_carry_verified_actor_attribution() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let identity = CallerIdentity {
        subject: "actor/jj-server-agents/e0-smoke".into(),
        actor_uid: Some("uid-e0".into()),
        actor_name: Some("e0-smoke".into()),
        atespace: Some("jj-server-agents".into()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };
    let project = unique("proj");
    let repo = unique("repo");
    let mut open = Request::new(OpenWorkspaceRequest {
        project_id: project.clone(),
        repo_id: repo.clone(),
        name: "main".into(),
        base_commit_id: String::new(),
    });
    open.extensions_mut().insert(identity.clone());
    let ws = h
        .svc
        .open_workspace(open)
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    let mut req = Request::new(RunActionsRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        actions: vec![act(action::Action::Commit(CommitAction {
            message: "attributed".into(),
            paths: vec![],
        }))],
    });
    req.extensions_mut().insert(identity.clone());
    let created = h.run_req(req).await.created_commit_id;

    let stored = h
        .store
        .get_commit(&project, &hex::decode(&created).unwrap())
        .await
        .unwrap();
    assert_eq!(
        stored
            .external_ids
            .get(ACTOR_SUB_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(identity.subject.as_bytes())
    );
    assert_eq!(
        stored
            .external_ids
            .get(ACTOR_UID_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(b"uid-e0".as_slice())
    );
    let author = stored.author.as_ref().unwrap();
    assert_eq!(author.name, "e0-smoke");
    assert_eq!(
        author.email,
        "e0-smoke@jj-server-agents.actors.jj-server.local"
    );
    // Attribution never enters the Git SHA-1 commit hash.
    let mut unattributed = stored.clone();
    unattributed.external_ids.clear();
    unattributed.commit_id.clear();
    assert_eq!(
        hex::encode(verify_or_compute_git_commit_hash(&mut unattributed).unwrap()),
        created
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admin_service_registers_deletes_and_reports_stats() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let admin = h.svc.admin_service();
    let project = unique("proj");
    let register = |format: i32| {
        admin.register_project(Request::new(RegisterProjectRequest {
            project_id: project.clone(),
            object_format: format,
        }))
    };
    assert!(register(0).await.unwrap().into_inner().created);
    assert!(!register(1).await.unwrap().into_inner().created);
    assert_eq!(register(2).await.unwrap_err().code(), Code::Unimplemented);

    let repo = unique("repo");
    let ws = h.open(&project, &repo, "").await.workspace_id;
    h.run(
        &ws,
        0,
        vec![act(action::Action::Commit(CommitAction {
            message: "c".into(),
            paths: vec![],
        }))],
    )
    .await;
    let stats = admin
        .get_stats(Request::new(GetStatsRequest::default()))
        .await
        .unwrap()
        .into_inner();
    assert!(stats.total_commits >= 1);
    assert!(stats.active_workspaces >= 1);

    let mirror = admin
        .mirror_tree(Request::new(MirrorTreeRequest::default()))
        .await
        .unwrap_err();
    assert_eq!(mirror.code(), Code::Unimplemented);

    let delete = || {
        admin.delete_repository(Request::new(DeleteRepositoryRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
        }))
    };
    assert!(delete().await.unwrap().into_inner().deleted);
    assert!(!delete().await.unwrap().into_inner().deleted);
}

struct NotifyOnDrop(Option<tokio::sync::oneshot::Sender<()>>);

impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_run_jj_blocking_cancels_inner_future_promptly() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use super::engine::run_jj_blocking;

    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (unblock_tx, unblock_rx) = tokio::sync::oneshot::channel::<()>();
    let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
    let after_await = Arc::new(AtomicBool::new(false));
    let after_await_worker = after_await.clone();

    let task = tokio::spawn(run_jj_blocking(move || async move {
        let _drop_guard = NotifyOnDrop(Some(dropped_tx));
        let _ = started_tx.send(());
        let _ = unblock_rx.await;
        after_await_worker.store(true, Ordering::SeqCst);
        Ok::<(), tonic::Status>(())
    }));

    tokio::time::timeout(Duration::from_secs(2), started_rx)
        .await
        .expect("worker should start promptly")
        .unwrap();

    // Dropping the outer `run_jj_blocking` future (via task abort) must cancel the inner
    // `handle.block_on` task so code after `.await` never runs.
    task.abort();
    let _ = task.await;

    tokio::time::timeout(Duration::from_secs(2), dropped_rx)
        .await
        .expect("dropping run_jj_blocking must drop the inner future promptly")
        .unwrap();

    let _ = unblock_tx.send(());
    assert!(!after_await.load(Ordering::SeqCst));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_jj_blocking_enforces_rpc_deadline_and_aborts_inner_future() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use super::engine::run_jj_blocking;

    // Warm Tokio's blocking pool before starting the deadline clock so heavy parallel test
    // load does not expire the deadline before `work_fut` is polled into `pending().await`.
    tokio::task::spawn_blocking(|| ()).await.unwrap();

    let (dropped_tx, mut dropped_rx) = tokio::sync::oneshot::channel();
    let after_await = Arc::new(AtomicBool::new(false));
    let after_await_worker = after_await.clone();

    let deadline = std::time::Instant::now() + Duration::from_millis(200);
    let err = crate::resilience::with_rpc_context(
        Some(deadline),
        None,
        run_jj_blocking(move || async move {
            let _drop_guard = NotifyOnDrop(Some(dropped_tx));
            std::future::pending::<()>().await;
            after_await_worker.store(true, Ordering::SeqCst);
            Ok::<(), tonic::Status>(())
        }),
    )
    .await
    .unwrap_err();

    assert_eq!(err.code(), Code::DeadlineExceeded);
    dropped_rx
        .try_recv()
        .expect("inner future must already be dropped when DeadlineExceeded returns");
    assert!(!after_await.load(Ordering::SeqCst));
}

#[test]
fn pre_blocking_repo_mutex_and_semaphore_avoid_pool_starvation_deadlock() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use super::engine::{RepoWriteLocks, run_jj_blocking, run_jj_blocking_with_slots};

    // Tiny blocking pool (4 threads) with 16 concurrent callers each performing an inner
    // `spawn_blocking` call (mimicking SQLite / LocalFsBlobStore). Acquiring `RepoWriteLocks`
    // inside `run_jj_blocking` or spawning unbounded `run_jj_blocking` tasks would deadlock all
    // 4 threads immediately.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(4)
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let write_locks = Arc::new(RepoWriteLocks::default());
        let repo_id = unique("starve-same-repo");
        let same_repo_tasks: Vec<_> = (0..16usize)
            .map(|i| {
                let repo_id = repo_id.clone();
                let write_locks = write_locks.clone();
                tokio::spawn(async move {
                    let guard = write_locks.lock_repo_write(&repo_id).await?;
                    run_jj_blocking(move || async move {
                        let _guard = guard;
                        let val = tokio::task::spawn_blocking(move || i * 2)
                            .await
                            .map_err(|e| tonic::Status::internal(e.to_string()))?;
                        Ok(val)
                    })
                    .await
                })
            })
            .collect();

        tokio::time::timeout(Duration::from_secs(5), async {
            for (i, task) in same_repo_tasks.into_iter().enumerate() {
                assert_eq!(task.await.unwrap().unwrap(), i * 2);
            }
        })
        .await
        .expect("same-repo callers queueing on lock_repo_write must not deadlock blocking pool");

        let slots = Arc::new(tokio::sync::Semaphore::new(2));
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let cross_repo_tasks: Vec<_> = (0..16usize)
            .map(|i| {
                let slots = slots.clone();
                let active = active.clone();
                let peak = peak.clone();
                tokio::spawn(async move {
                    run_jj_blocking_with_slots(&slots, move || async move {
                        let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(cur, Ordering::SeqCst);
                        let val = tokio::task::spawn_blocking(move || i + 1)
                            .await
                            .map_err(|e| tonic::Status::internal(e.to_string()))?;
                        active.fetch_sub(1, Ordering::SeqCst);
                        Ok(val)
                    })
                    .await
                })
            })
            .collect();

        tokio::time::timeout(Duration::from_secs(5), async {
            for (i, task) in cross_repo_tasks.into_iter().enumerate() {
                assert_eq!(task.await.unwrap().unwrap(), i + 1);
            }
        })
        .await
        .expect("semaphore-bounded run_jj_blocking must not starve inner spawn_blocking tasks");
        assert!(
            peak.load(Ordering::SeqCst) <= 2,
            "semaphore cap of 2 must bound concurrent workers (observed peak {})",
            peak.load(Ordering::SeqCst)
        );
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mutex_and_semaphore_waits_respect_rpc_deadline() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use super::engine::{RepoWriteLocks, run_jj_blocking_with_slots};

    let write_locks = RepoWriteLocks::default();
    let repo_id = unique("deadline-lock");
    let held_guard = write_locks.mutex_for(&repo_id).lock_owned().await;
    let deadline = std::time::Instant::now() + Duration::from_millis(30);
    let err = crate::resilience::with_rpc_context(
        Some(deadline),
        None,
        write_locks.lock_repo_write(&repo_id),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::DeadlineExceeded);
    drop(held_guard);

    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let held_permit = slots.clone().acquire_owned().await.unwrap();
    let invoked = Arc::new(AtomicBool::new(false));
    let invoked_worker = invoked.clone();
    let deadline = std::time::Instant::now() + Duration::from_millis(30);
    let err = crate::resilience::with_rpc_context(
        Some(deadline),
        None,
        run_jj_blocking_with_slots(&slots, move || async move {
            invoked_worker.store(true, Ordering::SeqCst);
            Ok::<(), tonic::Status>(())
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::DeadlineExceeded);
    assert!(!invoked.load(Ordering::SeqCst));
    drop(held_permit);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cas_backoff_respects_rpc_deadline() {
    use std::time::Duration;

    use super::engine::cas_backoff;

    let expired = std::time::Instant::now()
        .checked_sub(Duration::from_millis(1))
        .unwrap_or_else(std::time::Instant::now);
    let start = std::time::Instant::now();
    let err = crate::resilience::with_rpc_context(Some(expired), None, cas_backoff(6))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::DeadlineExceeded);
    assert!(
        start.elapsed() < Duration::from_millis(50),
        "expired deadline should fail immediately, took {:?}",
        start.elapsed()
    );

    let short = std::time::Instant::now() + Duration::from_millis(20);
    let start = std::time::Instant::now();
    let err = crate::resilience::with_rpc_context(Some(short), None, cas_backoff(6))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::DeadlineExceeded);
    assert!(
        start.elapsed() < Duration::from_millis(100),
        "insufficient deadline for backoff should fail fast, took {:?}",
        start.elapsed()
    );

    crate::resilience::with_rpc_context(None, None, cas_backoff(0))
        .await
        .expect("cas_backoff without deadline should succeed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconcile_kill_switch_blocks_quarantined_repo() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(CompositeStore::in_memory());
    let ks = crate::reconcile_op_heads::ReconcileKillSwitch::try_from_repo_lists(
        Vec::<&str>::new(),
        ["quar-repo"],
    )
    .unwrap();
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone()),
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: Some(dir.path().to_path_buf()),
            kill_switch: ks,
            ..WorkspacesConfig::default()
        },
    );
    store.register_project("proj-ks", None).await.unwrap();
    let err = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: "proj-ks".into(),
            repo_id: "quar-repo".into(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_and_close_workspace_sync_metadata_table() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone()),
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: Some(dir.path().to_path_buf()),
            ..WorkspacesConfig::default()
        },
    );
    store.register_project("proj-ws-sync", None).await.unwrap();
    let opened = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: "proj-ws-sync".into(),
            repo_id: "repo-ws-sync".into(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let persisted = store
        .get_workspace("repo-ws-sync", "default")
        .await
        .unwrap()
        .expect("Workspaces table row must exist after OpenWorkspace");
    assert_eq!(hex::encode(&persisted.commit_id), opened.wc_commit_id);
    assert_eq!(hex::encode(&persisted.operation_id), opened.operation_id);

    let closed = svc
        .close_workspace(Request::new(CloseWorkspaceRequest {
            workspace_id: opened.workspace_id,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(closed.closed);
    assert!(
        store
            .get_workspace("repo-ws-sync", "default")
            .await
            .unwrap()
            .is_none(),
        "Workspaces table row must be removed after CloseWorkspace"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_indexes_foreign_commit_from_sibling_repo() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone()),
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: Some(dir.path().to_path_buf()),
            ..WorkspacesConfig::default()
        },
    );
    store.register_project("proj-foreign", None).await.unwrap();

    // Author a commit in repo-a.
    let ws_a = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: "proj-foreign".into(),
            repo_id: "repo-a".into(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let committed = svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_a.workspace_id,
            min_seq: 0,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "foreign commit msg".into(),
                    paths: vec![],
                })),
            }],
        }))
        .await
        .unwrap()
        .into_inner();
    let foreign_commit_id = committed.created_commit_id;
    assert_eq!(foreign_commit_id.len(), 40);

    // Open sibling repo-b in the same project and query the foreign commit by full hex ID.
    let ws_b = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: "proj-foreign".into(),
            repo_id: "repo-b".into(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let q = svc
        .query(Request::new(QueryRequest {
            workspace_id: ws_b.workspace_id,
            min_seq: 0,
            command: "show".into(),
            args: vec![foreign_commit_id.clone()],
            max_bytes: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(q.exit_code, 0, "query output: {}", q.output);
    assert!(
        q.output.contains("foreign commit msg"),
        "expected foreign commit message in show output, got: {}",
        q.output
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_is_read_only_and_root_merge_parents_and_negative_min_seq_are_rejected() {
    use crate::auth::{CommitTokenAuthority, CommitTokenScope};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-ro");
    let repo = unique("repo-ro");
    let opened = h.open(&project, &repo, "").await;
    let ws = opened.workspace_id.clone();

    let committed = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "base commit".into(),
                paths: vec![],
            }))],
        )
        .await;
    let base_id = committed.created_commit_id;

    // Combining root() with another parent in New or Merge must fail with INVALID_ARGUMENT.
    let root_new_err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::New(NewAction {
                parent_revisions: vec!["root()".into(), base_id.clone()],
                message: "bad merge".into(),
                no_edit: true,
            }))],
        }))
        .await
        .unwrap_err();
    assert_eq!(root_new_err.code(), Code::InvalidArgument);

    let root_merge_err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec!["root()".into(), base_id.clone()],
                message: "bad merge".into(),
                bookmark_name: String::new(),
            }))],
        }))
        .await
        .unwrap_err();
    assert_eq!(root_merge_err.code(), Code::InvalidArgument);

    // Negative min_seq returns INVALID_ARGUMENT.
    let neg_err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: -1,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(neg_err.code(), Code::InvalidArgument);

    // Read-only worker-for-actor identity can call Query without needing write access.
    let worker_id = CallerIdentity {
        subject: "worker/ns/bot".into(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: true,
        kind: CallerKind::OidcActor,
    };
    let mut ro_query = Request::new(QueryRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        command: "log".into(),
        args: vec!["-n".into(), "5".into()],
        max_bytes: 0,
    });
    ro_query.extensions_mut().insert(worker_id);
    let q_resp = h.svc.query(ro_query).await.unwrap().into_inner();
    assert!(q_resp.output.contains("base commit"));

    // CommitTokenScope on Checkout rejects wrong project, wrong commit, and revset expressions.
    let authority =
        CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap();
    let (tok, _) = authority
        .mint(&project, &base_id, None, None, Some(300), "jj-build")
        .unwrap();
    let scope = CommitTokenScope::from(&authority.verify(&tok).unwrap());

    let mut wrong_commit = Request::new(CheckoutRequest {
        project_id: project.clone(),
        repo_id: repo.clone(),
        from_tree_id: String::new(),
        to_commit_id: "ab".repeat(20),
    });
    wrong_commit.extensions_mut().insert(scope.clone());
    assert_eq!(
        h.svc.checkout(wrong_commit).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    let mut revset_checkout = Request::new(CheckoutRequest {
        project_id: project.clone(),
        repo_id: repo,
        from_tree_id: String::new(),
        to_commit_id: "@".into(),
    });
    revset_checkout.extensions_mut().insert(scope.clone());
    assert_eq!(
        h.svc.checkout(revset_checkout).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    let mut ok_checkout = Request::new(CheckoutRequest {
        project_id: project,
        repo_id: String::new(),
        from_tree_id: String::new(),
        to_commit_id: base_id,
    });
    ok_checkout.extensions_mut().insert(scope);
    assert!(h.svc.checkout(ok_checkout).await.is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_workspace_and_unseeded_workspace_table_sync_and_backend_status_mapping() {
    use super::engine::backend_status;
    use crate::store::StoreError;

    // 1. Verify backend_status maps typed StoreError and BackendError variants to exact codes.
    assert_eq!(
        backend_status("ctx", StoreError::DeadlineExceeded("slow".into())).code(),
        Code::DeadlineExceeded
    );
    assert_eq!(
        backend_status("ctx", StoreError::Unavailable("down".into())).code(),
        Code::Unavailable
    );
    assert_eq!(
        backend_status("ctx", StoreError::ResourceExhausted("full".into())).code(),
        Code::ResourceExhausted
    );
    assert_eq!(
        backend_status(
            "ctx",
            jj_lib::backend::BackendError::Unsupported("bad parent".into())
        )
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        backend_status(
            "ctx",
            jj_lib::backend::BackendError::ObjectNotFound {
                object_type: "commit".into(),
                hash: "00".into(),
                source: Some("missing".into()),
            }
        )
        .code(),
        Code::NotFound
    );

    // 2. Two workspaces on the same repo: w2 advances the repo head, then w1 commits;
    // Workspaces[w1] must advance rather than failing CAS against w2's op_id.
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-2ws");
    let repo = unique("repo-2ws");
    h.store.register_project(&project, None).await.unwrap();

    let w1 = h
        .svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            name: "w1".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let w2 = h
        .svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project,
            repo_id: repo.clone(),
            name: "w2".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();

    // w2 commits (advancing repo head past w1's stored row op_id).
    h.run(
        &w2.workspace_id,
        0,
        vec![act(action::Action::Commit(CommitAction {
            message: "w2 commit".into(),
            paths: vec![],
        }))],
    )
    .await;

    // Now w1 commits; its Workspaces table row must advance to the new op_id.
    let w1_res = h
        .run(
            &w1.workspace_id,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "w1 commit".into(),
                paths: vec![],
            }))],
        )
        .await;
    let persisted_w1 = h
        .store
        .get_workspace(&repo, "w1")
        .await
        .unwrap()
        .expect("w1 row exists");
    assert_eq!(hex::encode(&persisted_w1.operation_id), w1_res.operation_id);

    // 3. Unseeded workspace row (deleted from Workspaces table, still in View): committing
    // re-inserts the Workspaces row cleanly.
    assert!(h.store.delete_workspace(&repo, "w1").await.unwrap());
    let w1_res2 = h
        .run(
            &w1.workspace_id,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "w1 after unseed".into(),
                paths: vec![],
            }))],
        )
        .await;
    let recreated_w1 = h
        .store
        .get_workspace(&repo, "w1")
        .await
        .unwrap()
        .expect("unseeded w1 row must be recreated");
    assert_eq!(
        hex::encode(&recreated_w1.operation_id),
        w1_res2.operation_id
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebase_rejects_cycles_and_root_in_multi_parent_insert_before() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-rebase");
    let repo = unique("repo-rebase");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    // Linear chain: root() -> A -> B -> C, plus side commit D on root().
    let a = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "A".into(),
                paths: vec![],
            }))],
        )
        .await
        .created_commit_id;
    let b = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "B".into(),
                paths: vec![],
            }))],
        )
        .await
        .created_commit_id;
    let c = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "C".into(),
                paths: vec![],
            }))],
        )
        .await
        .created_commit_id;
    let d = h
        .run(
            &ws,
            0,
            vec![act(action::Action::New(NewAction {
                parent_revisions: vec!["root()".into()],
                message: "D".into(),
                no_edit: true,
            }))],
        )
        .await
        .created_commit_id;

    // 1. insert_after=[C] + insert_before=[A] would create A -> ... -> C -> D -> A cycle.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Rebase(RebaseAction {
                revisions: vec![d.clone()],
                insert_after: vec![c.clone()],
                insert_before: vec![a.clone()],
                ..Default::default()
            }))],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // 2. Multi-target insert_after=[A, B] where A -> B puts B in both new_parents and new_children.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Rebase(RebaseAction {
                revisions: vec![d.clone()],
                insert_after: vec![a.clone(), b.clone()],
                ..Default::default()
            }))],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // 3. Multi-target insert_before=[A, B] where A -> B puts A in both new_parents and new_children.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Rebase(RebaseAction {
                revisions: vec![d.clone()],
                insert_before: vec![a.clone(), b.clone()],
                ..Default::default()
            }))],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // 4. Multi-target insert_before=[A, C] derives new_parents=[root(), B], which combines root()
    // with another parent and must be rejected.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws,
            min_seq: 0,
            actions: vec![act(action::Action::Rebase(RebaseAction {
                revisions: vec![d],
                insert_before: vec![a, c],
                ..Default::default()
            }))],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_table_cas_prevents_backward_overwrite_and_closed_resurrection() {
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;

    use super::engine::{RepoContext, run_jj_blocking};
    use super::sync_workspace_table_best_effort;

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-cas");
    let repo = unique("repo-cas");
    let ws_open = h.open(&project, &repo, "").await;
    let op1_bytes = hex::decode(&ws_open.operation_id).unwrap();

    // Advance twice: op1 -> op2 -> op3.
    let r2 = h
        .run(
            &ws_open.workspace_id,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "op2".into(),
                paths: vec![],
            }))],
        )
        .await;
    let op2_bytes = hex::decode(&r2.operation_id).unwrap();
    let r3 = h
        .run(
            &ws_open.workspace_id,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "op3".into(),
                paths: vec![],
            }))],
        )
        .await;
    let op3_bytes = hex::decode(&r3.operation_id).unwrap();

    let ctx = RepoContext {
        store: h.store.clone(),
        project_id: project.clone(),
        repo_id: repo.clone(),
        identity: None,
        index_root: h._index_dir.path().to_path_buf(),
        kill_switch: crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        metrics: ServerMetrics::new(),
    };

    // Load op2 and op3 Operation/Commit snapshots via jj_lib.
    let (op2_bytes_c, op3_bytes_c, ctx_c) = (op2_bytes.clone(), op3_bytes.clone(), ctx.clone());
    let (store_c, project_c, repo_c) = (h.store.clone(), project.clone(), repo.clone());
    run_jj_blocking(move || async move {
        let head_repo = ctx_c.load_at_single_head().await?;
        let op3 = head_repo.operation().clone();
        assert_eq!(op3.id().as_bytes(), op3_bytes_c.as_slice());
        let op2 = op3.parents().await.unwrap().pop().unwrap();
        assert_eq!(op2.id().as_bytes(), op2_bytes_c.as_slice());

        let ws_name = jj_lib::ref_name::WorkspaceName::new("main");
        let wc3_id = head_repo.view().get_wc_commit_id(ws_name).unwrap().clone();
        let wc3 = head_repo.store().get_commit_async(&wc3_id).await.unwrap();
        let wc2_id = op2
            .view()
            .await
            .unwrap()
            .get_wc_commit_id(ws_name)
            .unwrap()
            .clone();
        let wc2 = head_repo.store().get_commit_async(&wc2_id).await.unwrap();

        // 1. Stale replica finishing op2 after op3 already updated Workspaces must NOT overwrite
        // op3 backwards (neither when pre_publish had op1 nor when pre_publish was None).
        sync_workspace_table_best_effort(
            &store_c,
            &project_c,
            &repo_c,
            "main",
            None,
            &op2,
            &wc2,
            Some(&op1_bytes),
        )
        .await;
        let row = store_c
            .get_workspace(&repo_c, "main")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.operation_id, op3_bytes_c, "must not regress op3 -> op2");

        sync_workspace_table_best_effort(
            &store_c, &project_c, &repo_c, "main", None, &op2, &wc2, None,
        )
        .await;
        let row = store_c
            .get_workspace(&repo_c, "main")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.operation_id, op3_bytes_c,
            "insert-if-absent must not overwrite existing newer row"
        );

        // 2. Legitimate catch-up: row is at op2 (strict ancestor of op3), caller had stale
        // pre_publish=op1 -> CAS conflict re-reads op2, verifies strict ancestor, advances to op3.
        let mut stale_row = row.clone();
        stale_row.operation_id = op2_bytes_c.clone();
        stale_row.commit_id = wc2.id().as_bytes().to_vec();
        store_c
            .put_workspace_cas_for_project(&project_c, &stale_row, Some(&op3_bytes_c))
            .await
            .unwrap();
        sync_workspace_table_best_effort(
            &store_c,
            &project_c,
            &repo_c,
            "main",
            None,
            &op3,
            &wc3,
            Some(&op1_bytes),
        )
        .await;
        let row = store_c
            .get_workspace(&repo_c, "main")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.operation_id, op3_bytes_c,
            "strict-ancestor CAS retry must advance op2 -> op3"
        );

        // 3. Concurrent CloseWorkspace deletes the row after pre_publish observed op2 -> stale
        // post-publish sync must NOT resurrect the deleted row.
        assert!(store_c.delete_workspace(&repo_c, "main").await.unwrap());
        sync_workspace_table_best_effort(
            &store_c,
            &project_c,
            &repo_c,
            "main",
            None,
            &op3,
            &wc3,
            Some(&op2_bytes_c),
        )
        .await;
        assert!(
            store_c
                .get_workspace(&repo_c, "main")
                .await
                .unwrap()
                .is_none(),
            "closed workspace must not be resurrected by stale post-publish sync"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_diff_bounds_revisions_and_enforces_byte_cap_incrementally() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;

    use super::engine::{RepoContext, run_jj_blocking};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-diffcap");
    let repo = unique("repo-diffcap");
    let opened = h.open(&project, &repo, "").await;

    // Seed several commits with large file diffs directly through jj_lib so Query("diff", ["-r", ...])
    // has substantial unified diff output to cap.
    let ctx = RepoContext {
        store: h.store.clone(),
        project_id: project.clone(),
        repo_id: repo.clone(),
        identity: None,
        index_root: h._index_dir.path().to_path_buf(),
        kill_switch: crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        metrics: ServerMetrics::new(),
    };
    let seeded_commits = run_jj_blocking(move || async move {
        let mut loaded = ctx.load_at_single_head().await?;
        let mut tx = loaded.start_transaction();
        let store = tx.repo().store().clone();
        let ws_name = jj_lib::ref_name::WorkspaceName::new("main");
        let mut parent_id = tx.repo().view().get_wc_commit_id(ws_name).unwrap().clone();
        let mut ids = Vec::new();
        for idx in 0..8usize {
            let path = format!("file_{idx}.txt");
            let repo_path = RepoPath::from_internal_string(&path).unwrap();
            let payload: Vec<u8> = (0..120)
                .map(|line| format!("commit {idx} line {line:03} padding-bytes-0123456789\n"))
                .collect::<String>()
                .into_bytes();
            let file_id = store
                .write_file(repo_path, &mut payload.as_slice())
                .await
                .unwrap();
            let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
                store.clone(),
                store.empty_tree_id().clone(),
            ));
            builder.set_or_remove(
                repo_path.to_owned(),
                Some(TreeValue::File {
                    id: file_id,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                }),
            );
            let tree = builder.write_tree().await.unwrap();
            let commit = tx
                .repo_mut()
                .new_commit(vec![parent_id], tree)
                .set_description(format!("big commit {idx}"))
                .write()
                .await
                .unwrap();
            parent_id = commit.id().clone();
            ids.push(parent_id.hex());
        }
        let tip = tx
            .repo()
            .store()
            .get_commit_async(&parent_id)
            .await
            .unwrap();
        tx.repo_mut().edit(ws_name.to_owned(), &tip).await.unwrap();
        loaded = tx.commit("seed large commits").await.unwrap();
        assert!(!loaded.op_id().as_bytes().is_empty());
        Ok(ids)
    })
    .await
    .unwrap();

    // Small byte cap must stop early, return valid UTF-8 <= max_bytes, set truncated=true, and
    // avoid resolving/rendering all 8 commits.
    let capped = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: opened.workspace_id.clone(),
            min_seq: 0,
            command: "diff".into(),
            args: vec!["-r".into(), "all()".into()],
            max_bytes: 512,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(capped.truncated, "expected diff output to be truncated");
    assert!(capped.output.len() <= 512, "len={}", capped.output.len());
    assert!(
        capped.resolved_commit_ids.len() < seeded_commits.len(),
        "incremental cap should stop before iterating all {} commits (visited {})",
        seeded_commits.len(),
        capped.resolved_commit_ids.len()
    );

    // Log -p with small max_bytes also stops early and caps output cleanly.
    let log_capped = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: opened.workspace_id,
            min_seq: 0,
            command: "log".into(),
            args: vec!["-p".into(), "-r".into(), "all()".into()],
            max_bytes: 512,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(log_capped.truncated);
    assert!(log_capped.output.len() <= 512);
    assert!(log_capped.resolved_commit_ids.len() < seeded_commits.len());
}

#[test]
fn backend_status_redacts_io_errors_and_maps_edit_and_root_errors() {
    use super::engine::backend_status;
    use crate::store::StoreError;

    // Raw io::Error containing host paths must be logged server-side and redacted on the wire.
    let io_err = std::io::Error::new(
        std::io::ErrorKind::PermissionDenied,
        "cannot open /var/lib/secret-host-dir/index/segments",
    );
    let status = backend_status("create workspace index directory", io_err);
    assert_eq!(status.code(), Code::Internal);
    assert_eq!(status.message(), "internal server error");
    assert!(!status.message().contains("/var/lib/secret-host-dir"));

    // StoreError::Backend is delegated to StoreError's From impl (sanitized/redacted).
    let store_status = backend_status(
        "load commit",
        StoreError::Backend("SQLSTATE 42P01 /etc/secret.conf".into()),
    );
    assert_eq!(store_status.code(), Code::Internal);
    assert!(!store_status.message().contains("SQLSTATE"));
    assert!(!store_status.message().contains("/etc/secret.conf"));

    // RewriteRootCommit and EditCommitError variants map accurately.
    assert_eq!(
        backend_status("set wc", jj_lib::repo::RewriteRootCommit).code(),
        Code::InvalidArgument
    );
    assert_eq!(
        backend_status(
            "edit commit",
            jj_lib::repo::EditCommitError::RewriteRootCommit(jj_lib::repo::RewriteRootCommit)
        )
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        backend_status(
            "edit commit",
            jj_lib::repo::EditCommitError::BackendError(jj_lib::backend::BackendError::Other(
                Box::new(StoreError::Unavailable("spanny down".into()))
            ))
        )
        .code(),
        Code::Unavailable
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admin_delete_repository_does_not_leak_foreign_project_id_and_enforces_auth_first() {
    use crate::auth::ProjectAccessPolicy;

    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("repo-secret", Some("proj-secret"), None)
        .await
        .unwrap();
    store.register_project("proj-allowed", None).await.unwrap();

    let policy = ProjectAccessPolicy::parse("proj-allowed=ns/sa-allowed").unwrap();
    let authorizer = AuthorizedStoreFactory::new(store.clone())
        .with_project_access_policy(Some(Arc::new(policy)))
        .with_actor_repo_suffix_enforcement(true);
    let dir = tempfile::tempdir().unwrap();
    let svc = JjServerWorkspacesService::new(
        authorizer,
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: Some(dir.path().to_path_buf()),
            ..WorkspacesConfig::default()
        },
    );
    let admin = svc.admin_service();

    // K8s SA authorized only on `proj-allowed` calling DeleteRepository with a forbidden
    // `project_id="proj-other"` on `repo-secret` must get PermissionDenied mentioning only
    // `proj-other` and NEVER leaking `proj-secret`.
    let sa_identity = CallerIdentity {
        subject: "system:serviceaccount:ns:sa-allowed".into(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::K8sServiceAccount,
    };
    let mut req = Request::new(DeleteRepositoryRequest {
        project_id: "proj-other".into(),
        repo_id: "repo-secret".into(),
    });
    req.extensions_mut().insert(sa_identity);
    let err = admin.delete_repository(req).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert!(
        !err.message().contains("proj-secret"),
        "error leaked foreign project_id: {}",
        err.message()
    );

    // OIDC actor attempting to delete another actor's repo must be rejected by
    // ensure_repo_write_authorized before any lookup.
    let actor_identity = CallerIdentity {
        subject: "actor/ns/alice".into(),
        actor_uid: Some("uid-alice".into()),
        actor_name: Some("alice".into()),
        atespace: Some("ns".into()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };
    let mut actor_req = Request::new(DeleteRepositoryRequest {
        project_id: String::new(),
        repo_id: "repo-secret".into(),
    });
    actor_req.extensions_mut().insert(actor_identity);
    let err = admin.delete_repository(actor_req).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert!(!err.message().contains("proj-secret"));
    assert!(
        store
            .ensure_repo_registered("repo-secret", "verify repo kept")
            .await
            .is_ok()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quarantine_runs_after_auth_and_rechecks_inside_load_at_single_head() {
    use super::engine::RepoContext;
    use crate::reconcile_op_heads::{ReconcileKillSwitch, ReconcileRepoMode};

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(CompositeStore::in_memory());
    let ks = ReconcileKillSwitch::try_from_repo_lists(Vec::<&str>::new(), ["app_ns_bob"]).unwrap();
    let metrics = ServerMetrics::new();
    let authorizer =
        AuthorizedStoreFactory::new(store.clone()).with_actor_repo_suffix_enforcement(true);
    let svc = JjServerWorkspacesService::new(
        authorizer,
        metrics.clone(),
        WorkspacesConfig {
            index_dir: Some(dir.path().to_path_buf()),
            kill_switch: ks.clone(),
            ..WorkspacesConfig::default()
        },
    );
    store
        .register_repo_in_project("app_ns_bob", Some("proj-q"), None)
        .await
        .unwrap();

    // Unauthorized actor targeting quarantined repo must get PermissionDenied (NOT
    // FailedPrecondition) and must NOT increment the quarantine metric.
    let alice = CallerIdentity {
        subject: "actor/ns/alice".into(),
        actor_uid: Some("uid-alice".into()),
        actor_name: Some("alice".into()),
        atespace: Some("ns".into()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };
    let mut open_req = Request::new(OpenWorkspaceRequest {
        project_id: "proj-q".into(),
        repo_id: "app_ns_bob".into(),
        name: "default".into(),
        base_commit_id: String::new(),
    });
    open_req.extensions_mut().insert(alice.clone());
    assert_eq!(
        svc.open_workspace(open_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    let mut ra_req = Request::new(RunActionsRequest {
        workspace_id: "app_ns_bob/default".into(),
        min_seq: 0,
        actions: vec![],
    });
    ra_req.extensions_mut().insert(alice.clone());
    assert_eq!(
        svc.run_actions(ra_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    let mut close_req = Request::new(CloseWorkspaceRequest {
        workspace_id: "app_ns_bob/default".into(),
    });
    close_req.extensions_mut().insert(alice);
    assert_eq!(
        svc.close_workspace(close_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    assert_eq!(metrics.snapshot().reconcile_kill_switch_quarantine_total, 0);

    // Authorized owner hitting quarantined repo gets FailedPrecondition and increments metric.
    let bob = CallerIdentity {
        subject: "actor/ns/bob".into(),
        actor_uid: Some("uid-bob".into()),
        actor_name: Some("bob".into()),
        atespace: Some("ns".into()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };
    let mut bob_open = Request::new(OpenWorkspaceRequest {
        project_id: "proj-q".into(),
        repo_id: "app_ns_bob".into(),
        name: "default".into(),
        base_commit_id: String::new(),
    });
    bob_open.extensions_mut().insert(bob);
    assert_eq!(
        svc.open_workspace(bob_open).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(metrics.snapshot().reconcile_kill_switch_quarantine_total, 1);

    // RepoContext::load_at_single_head must also enforce quarantine BEFORE the single-head fast
    // path and record the metric (e.g., if quarantine is toggled on dynamically).
    let ctx = RepoContext {
        store: store.clone(),
        project_id: "proj-q".into(),
        repo_id: "app_ns_bob".into(),
        identity: None,
        index_root: dir.path().to_path_buf(),
        kill_switch: ks.clone(),
        metrics: metrics.clone(),
    };
    assert_eq!(ks.mode_for("app_ns_bob"), ReconcileRepoMode::Quarantine);
    let err = ctx.load_at_single_head().await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(metrics.snapshot().reconcile_kill_switch_quarantine_total, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn validation_rejects_control_chars_bad_merge_bookmark_and_invalid_checkout_repo_id() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-val");
    let repo = unique("repo-val");
    let opened = h.open(&project, &repo, "").await;

    // Blank / control-char workspace names rejected.
    for bad_ws in ["   ", "foo\nbar", "foo\0bar"] {
        let err = h
            .svc
            .open_workspace(Request::new(OpenWorkspaceRequest {
                project_id: project.clone(),
                repo_id: repo.clone(),
                name: bad_ws.into(),
                base_commit_id: String::new(),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "ws={bad_ws:?}");
    }

    // MergeAction rejects invalid bookmark names (control chars / > 256 bytes / whitespace-only).
    let long_bm = "b".repeat(257);
    for bad_bm in ["   ", "main\n", "bad\0name", long_bm.as_str()] {
        let err = h
            .svc
            .run_actions(Request::new(RunActionsRequest {
                workspace_id: opened.workspace_id.clone(),
                min_seq: 0,
                actions: vec![act(action::Action::Merge(MergeAction {
                    parent_revisions: vec!["@".into()],
                    message: "m".into(),
                    bookmark_name: bad_bm.into(),
                }))],
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "bm={bad_bm:?}");
    }

    // Full-hex Checkout rejects malformed non-empty repo_id.
    let err = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project,
            repo_id: "../bad".into(),
            from_tree_id: String::new(),
            to_commit_id: opened.wc_commit_id,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // On Unix, the index root and per-repo index directory must have mode 0o700.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let root_mode = std::fs::metadata(h._index_dir.path())
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(root_mode, 0o700);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_scoped_token_rejected_on_query_and_admin_get_stats() {
    use crate::auth::{CommitTokenAuthority, CommitTokenScope};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let admin = h.svc.admin_service();
    let project = unique("proj-cs-reject");
    let repo = unique("repo-cs-reject");
    let opened = h.open(&project, &repo, "").await;

    let authority =
        CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap();
    let (tok, _) = authority
        .mint(&project, &opened.wc_commit_id, None, None, Some(300), "bot")
        .unwrap();
    let scope = CommitTokenScope::from(&authority.verify(&tok).unwrap());
    let commit_identity = CallerIdentity {
        subject: "bot".into(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: true,
        kind: CallerKind::CommitScoped,
    };

    // Query rejects both CommitTokenScope and CallerKind::CommitScoped.
    let mut q_scope = Request::new(QueryRequest {
        workspace_id: opened.workspace_id.clone(),
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
    });
    q_scope.extensions_mut().insert(scope.clone());
    assert_eq!(
        h.svc.query(q_scope).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    let mut q_ident = Request::new(QueryRequest {
        workspace_id: opened.workspace_id,
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
    });
    q_ident.extensions_mut().insert(commit_identity.clone());
    assert_eq!(
        h.svc.query(q_ident).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    // Admin.GetStats rejects both CommitTokenScope and CallerKind::CommitScoped.
    let mut s_scope = Request::new(GetStatsRequest::default());
    s_scope.extensions_mut().insert(scope);
    assert_eq!(
        admin.get_stats(s_scope).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    let mut s_ident = Request::new(GetStatsRequest::default());
    s_ident.extensions_mut().insert(commit_identity);
    assert_eq!(
        admin.get_stats(s_ident).await.unwrap_err().code(),
        Code::PermissionDenied
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_actions_rejects_unknown_and_closed_workspaces() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-unknown-ws");
    let repo = unique("repo-unknown-ws");
    let opened = h.open(&project, &repo, "").await;

    // Unknown workspace in an existing repo returns NOT_FOUND and does not create a row.
    let unknown_ws = format!("{repo}/never-opened");
    for actions in [
        vec![],
        vec![act(action::Action::Commit(CommitAction {
            message: "should fail".into(),
            paths: vec![],
        }))],
    ] {
        let err = h
            .svc
            .run_actions(Request::new(RunActionsRequest {
                workspace_id: unknown_ws.clone(),
                min_seq: 0,
                actions,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
    }
    assert!(
        h.store
            .get_workspace(&repo, "never-opened")
            .await
            .unwrap()
            .is_none()
    );

    // Closed workspace returns NOT_FOUND and is not resurrected.
    let closed = h
        .svc
        .close_workspace(Request::new(CloseWorkspaceRequest {
            workspace_id: opened.workspace_id.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(closed.closed);

    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: opened.workspace_id,
            min_seq: 0,
            actions: vec![act(action::Action::Describe(DescribeAction {
                revision: "@".into(),
                message: "resurrect".into(),
            }))],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    assert!(
        h.store
            .get_workspace(&repo, "main")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_action_refuses_backwards_or_sideways_bookmark_move() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-merge-ff");
    let repo = unique("repo-merge-ff");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    let a = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "A".into(),
                paths: vec![],
            }))],
        )
        .await
        .created_commit_id;
    let b = h
        .run(
            &ws,
            0,
            vec![act(action::Action::New(NewAction {
                parent_revisions: vec![a.clone()],
                message: "B".into(),
                no_edit: true,
            }))],
        )
        .await
        .created_commit_id;
    let c = h
        .run(
            &ws,
            0,
            vec![act(action::Action::New(NewAction {
                parent_revisions: vec![a.clone()],
                message: "C".into(),
                no_edit: true,
            }))],
        )
        .await
        .created_commit_id;

    // Point `main` at B.
    h.run(
        &ws,
        0,
        vec![act(action::Action::BookmarkSet(BookmarkSetAction {
            name: "main".into(),
            revision: b.clone(),
            allow_backwards: false,
        }))],
    )
    .await;

    // Sideways merge (parents [A, C] do not include B) must fail with FAILED_PRECONDITION.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![a.clone(), c.clone()],
                message: "sideways".into(),
                bookmark_name: "main".into(),
            }))],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    // Backwards merge onto [A] must also fail with FAILED_PRECONDITION.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![a],
                message: "backwards".into(),
                bookmark_name: "main".into(),
            }))],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    // Bookmark `main` must still point to B.
    let show = h.query(&ws, 0, "show", &["main", "--no-patch"]).await;
    assert_eq!(field(&show, "Commit ID:"), b);

    // True fast-forward merge including B succeeds.
    let merged = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![b, c],
                message: "ff merge".into(),
                bookmark_name: "main".into(),
            }))],
        )
        .await;
    let show = h.query(&ws, 0, "show", &["main", "--no-patch"]).await;
    assert_eq!(field(&show, "Commit ID:"), merged.created_commit_id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conflicted_root_tree_returns_empty_tree_id_in_open_and_checkout() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;

    use super::engine::{RepoContext, run_jj_blocking};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-conflict-tree");
    let repo = unique("repo-conflict-tree");
    let opened = h.open(&project, &repo, "").await;

    let ctx = RepoContext {
        store: h.store.clone(),
        project_id: project.clone(),
        repo_id: repo.clone(),
        identity: None,
        index_root: h._index_dir.path().to_path_buf(),
        kill_switch: crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        metrics: ServerMetrics::new(),
    };
    let (left_id, right_id) = run_jj_blocking(move || async move {
        let loaded = ctx.load_at_single_head().await?;
        let mut tx = loaded.start_transaction();
        let store = tx.repo().store().clone();
        let root_id = store.root_commit_id().clone();
        let path = RepoPath::from_internal_string("conflict.txt").unwrap();

        let mut make_side = async |content: &[u8], msg: &str| {
            let file_id = store.write_file(path, &mut &content[..]).await.unwrap();
            let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
                store.clone(),
                store.empty_tree_id().clone(),
            ));
            builder.set_or_remove(
                path.to_owned(),
                Some(TreeValue::File {
                    id: file_id,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                }),
            );
            let tree = builder.write_tree().await.unwrap();
            tx.repo_mut()
                .new_commit(vec![root_id.clone()], tree)
                .set_description(msg)
                .write()
                .await
                .unwrap()
                .id()
                .hex()
        };
        let left = make_side(b"left content\n", "left").await;
        let right = make_side(b"right content\n", "right").await;
        tx.commit("seed conflicting sides").await.unwrap();
        Ok((left, right))
    })
    .await
    .unwrap();

    let merged = h
        .run(
            &opened.workspace_id,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![left_id, right_id],
                message: "conflicted merge".into(),
                bookmark_name: String::new(),
            }))],
        )
        .await;
    assert_eq!(merged.conflicted_paths, vec!["conflict.txt"]);

    // Checkout of the conflicted commit must return an empty tree_id (NOT EMPTY_TREE_ID_HEX).
    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            to_commit_id: merged.created_commit_id.clone(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(co.tree_id, "");
    assert_eq!(co.changes.len(), 1);

    // OpenWorkspace seated on the conflicted commit must also return an empty tree_id.
    let opened_conflicted = h
        .svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project,
            repo_id: repo,
            name: "conflicted-ws".into(),
            base_commit_id: merged.created_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(opened_conflicted.tree_id, "");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn diff_trees_to_changes_enforces_byte_and_entry_caps() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;

    use super::engine::{RepoContext, run_jj_blocking};
    use super::snapshot::diff_trees_to_changes;

    let store = Arc::new(CompositeStore::in_memory());
    let dir = tempfile::tempdir().unwrap();
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone()),
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: Some(dir.path().to_path_buf()),
            max_message_bytes: 256,
            ..WorkspacesConfig::default()
        },
    );
    let project = unique("proj-cap");
    let repo = unique("repo-cap");
    svc.open_workspace(Request::new(OpenWorkspaceRequest {
        project_id: project.clone(),
        repo_id: repo.clone(),
        name: "main".into(),
        base_commit_id: String::new(),
    }))
    .await
    .unwrap();

    let ctx = RepoContext {
        store: store.clone(),
        project_id: project.clone(),
        repo_id: repo.clone(),
        identity: None,
        index_root: dir.path().to_path_buf(),
        kill_switch: crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        metrics: ServerMetrics::new(),
    };
    let commit_id = run_jj_blocking(move || async move {
        let loaded = ctx.load_at_single_head().await?;
        let mut tx = loaded.start_transaction();
        let jj_store = tx.repo().store().clone();
        let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
            jj_store.clone(),
            jj_store.empty_tree_id().clone(),
        ));
        for name in ["a.bin", "b.bin"] {
            let p = RepoPath::from_internal_string(name).unwrap();
            let payload = vec![b'x'; 200];
            let fid = jj_store
                .write_file(p, &mut payload.as_slice())
                .await
                .unwrap();
            builder.set_or_remove(
                p.to_owned(),
                Some(TreeValue::File {
                    id: fid,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                }),
            );
        }
        let tree = builder.write_tree().await.unwrap();
        let empty = MergedTree::resolved(jj_store.clone(), jj_store.empty_tree_id().clone());

        // Entry-count cap exceeded fails fast with ResourceExhausted.
        let entry_err = diff_trees_to_changes(&jj_store, &empty, &tree, 10_000, 1)
            .await
            .unwrap_err();
        assert_eq!(entry_err.code(), Code::ResourceExhausted);

        // Byte cap exceeded (400 bytes > 256) fails fast with ResourceExhausted.
        let byte_err = diff_trees_to_changes(&jj_store, &empty, &tree, 256, 100)
            .await
            .unwrap_err();
        assert_eq!(byte_err.code(), Code::ResourceExhausted);

        // Within both caps succeeds.
        let ok = diff_trees_to_changes(&jj_store, &empty, &tree, 1024, 2)
            .await
            .unwrap();
        assert_eq!(ok.len(), 2);

        let c = tx
            .repo_mut()
            .new_commit(vec![jj_store.root_commit_id().clone()], tree)
            .set_description("two files")
            .write()
            .await
            .unwrap();
        let hex = c.id().hex();
        tx.commit("seed capped files").await.unwrap();
        Ok(hex)
    })
    .await
    .unwrap();

    // Checkout RPC using service's max_message_bytes=256 fails fast with ResourceExhausted.
    let err = svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project,
            to_commit_id: commit_id,
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_scope_tree_auth_fast_paths_root_trees_and_caps_subtree_walk() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;

    use super::collect_reachable_trees_capped;
    use super::engine::{RepoContext, run_jj_blocking};
    use crate::auth::{CommitTokenAuthority, CommitTokenScope};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-scope-tree");
    let repo = unique("repo-scope-tree");
    h.open(&project, &repo, "").await;

    let ctx = RepoContext {
        store: h.store.clone(),
        project_id: project.clone(),
        repo_id: repo.clone(),
        identity: None,
        index_root: h._index_dir.path().to_path_buf(),
        kill_switch: crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        metrics: ServerMetrics::new(),
    };
    let (commit_hex, root_tree_hex, sub_tree_hex, unrelated_tree_hex) =
        run_jj_blocking(move || async move {
            let loaded = ctx.load_at_single_head().await?;
            let mut tx = loaded.start_transaction();
            let jj_store = tx.repo().store().clone();
            let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
                jj_store.clone(),
                jj_store.empty_tree_id().clone(),
            ));
            for rel in ["d1/a.txt", "d2/b.txt", "d3/c.txt"] {
                let p = RepoPath::from_internal_string(rel).unwrap();
                let fid = jj_store.write_file(p, &mut &b"hi"[..]).await.unwrap();
                builder.set_or_remove(
                    p.to_owned(),
                    Some(TreeValue::File {
                        id: fid,
                        executable: false,
                        copy_id: jj_lib::backend::CopyId::placeholder(),
                    }),
                );
            }
            let tree = builder.write_tree().await.unwrap();
            let root_tid = tree.tree_ids().as_resolved().unwrap().clone();
            let c = tx
                .repo_mut()
                .new_commit(vec![jj_store.root_commit_id().clone()], tree)
                .set_description("nested dirs")
                .write()
                .await
                .unwrap();

            // Build an unrelated tree not reachable from `c`.
            let mut other_builder = MergedTreeBuilder::new(MergedTree::resolved(
                jj_store.clone(),
                jj_store.empty_tree_id().clone(),
            ));
            let op = RepoPath::from_internal_string("secret.txt").unwrap();
            let ofid = jj_store.write_file(op, &mut &b"secret"[..]).await.unwrap();
            other_builder.set_or_remove(
                op.to_owned(),
                Some(TreeValue::File {
                    id: ofid,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                }),
            );
            let other_tree = other_builder.write_tree().await.unwrap();
            let other_tid = other_tree.tree_ids().as_resolved().unwrap().clone();

            // Pick a child subtree ID from root_tid.
            let entries = ctx
                .store
                .get_tree(&ctx.project_id, root_tid.as_bytes())
                .await
                .unwrap();
            let sub_tid = entries
                .into_iter()
                .find_map(|e| match e.value.and_then(|v| v.value) {
                    Some(jj_server_common::backend::tree_value::Value::TreeId(id)) => Some(id),
                    _ => None,
                })
                .expect("expected at least one nested subtree");

            tx.commit("seed nested trees").await.unwrap();
            Ok((
                c.id().hex(),
                root_tid.hex(),
                hex::encode(sub_tid),
                other_tid.hex(),
            ))
        })
        .await
        .unwrap();

    // Capped tree walk rejects wide tree BEFORE inserting beyond max_trees.
    let err = collect_reachable_trees_capped(
        &h.store,
        &project,
        vec![hex::decode(&root_tree_hex).unwrap()],
        3,
    )
    .await
    .err()
    .expect("3 subtrees + root + empty exceeds max_trees=3");
    assert_eq!(err.code(), Code::ResourceExhausted);

    let authority =
        CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap();
    let (tok, _) = authority
        .mint(&project, &commit_hex, None, None, Some(300), "bot")
        .unwrap();
    let scope = CommitTokenScope::from(&authority.verify(&tok).unwrap());

    // Fast path: root tree of `commit_hex` succeeds without populating commit_scope_cache.
    let mut root_req = Request::new(CheckoutRequest {
        project_id: project.clone(),
        repo_id: String::new(),
        from_tree_id: root_tree_hex,
        to_commit_id: commit_hex.clone(),
    });
    root_req.extensions_mut().insert(scope.clone());
    assert!(h.svc.checkout(root_req).await.is_ok());
    assert!(
        h.svc.inner.commit_scope_cache.lock().unwrap().is_empty(),
        "root-tree fast path must avoid full subtree walk"
    );

    // Nested subtree falls back to walk and is authorized.
    let mut sub_req = Request::new(CheckoutRequest {
        project_id: project.clone(),
        repo_id: String::new(),
        from_tree_id: sub_tree_hex,
        to_commit_id: commit_hex.clone(),
    });
    sub_req.extensions_mut().insert(scope.clone());
    assert!(h.svc.checkout(sub_req).await.is_ok());

    // Unrelated tree is rejected with PermissionDenied.
    let mut bad_req = Request::new(CheckoutRequest {
        project_id: project,
        repo_id: String::new(),
        from_tree_id: unrelated_tree_hex,
        to_commit_id: commit_hex,
    });
    bad_req.extensions_mut().insert(scope);
    assert_eq!(
        h.svc.checkout(bad_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
}

#[test]
fn build_path_matcher_rejects_empty_root_and_validates_after_dot() {
    use jj_lib::repo_path::RepoPath;

    use super::revset_eval::build_path_matcher;

    for bad in [
        vec!["".to_string()],
        vec!["/".to_string()],
        vec!["///".to_string()],
        vec![".".to_string(), "../bad".to_string()],
        vec!["./".to_string(), "".to_string()],
        vec![".".to_string(), "/etc".to_string()],
        vec![".".to_string(), ".jj/store".to_string()],
    ] {
        let err = build_path_matcher(&bad).expect_err("must fail");
        assert_eq!(err.code(), Code::InvalidArgument, "paths={bad:?}");
    }

    for good in [
        vec![".".to_string()],
        vec!["./".to_string()],
        vec![".".to_string(), "src/".to_string()],
    ] {
        let matcher = build_path_matcher(&good).expect("must succeed");
        assert!(matcher.matches(RepoPath::from_internal_string("any/file.rs").unwrap()));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_log_template_caps_length_and_bounds_expansion() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-tmpl");
    let repo = unique("repo-tmpl");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    let big_desc = "D".repeat(4096);
    h.run(
        &ws,
        0,
        vec![act(action::Action::Commit(CommitAction {
            message: big_desc,
            paths: vec![],
        }))],
    )
    .await;

    // Template longer than 4 KiB is rejected with INVALID_ARGUMENT.
    let oversized = "x".repeat(4097);
    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "log".into(),
            args: vec!["-T".into(), oversized],
            max_bytes: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // Repeating `description` many times with small max_bytes streams bounded output and truncates.
    let repeated = "description ".repeat(100);
    let resp = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws,
            min_seq: 0,
            command: "log".into(),
            args: vec!["-r".into(), "@-".into(), "-T".into(), repeated],
            max_bytes: 256,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(resp.truncated);
    assert!(resp.output.len() <= 256);
    assert!(resp.output.starts_with("DDDD"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_workspace_checks_repo_ownership_before_quarantine_and_hides_bound_project() {
    use crate::auth::ProjectAccessPolicy;
    use crate::reconcile_op_heads::ReconcileKillSwitch;

    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("repo-secret", Some("proj-secret"), None)
        .await
        .unwrap();
    store.register_project("proj-allowed", None).await.unwrap();

    let policy = ProjectAccessPolicy::parse("proj-allowed=ns/sa-allowed").unwrap();
    let authorizer = AuthorizedStoreFactory::new(store.clone())
        .with_project_access_policy(Some(Arc::new(policy)));
    let ks = ReconcileKillSwitch::try_from_repo_lists(Vec::<&str>::new(), ["repo-secret"]).unwrap();
    let metrics = ServerMetrics::new();
    let dir = tempfile::tempdir().unwrap();
    let svc = JjServerWorkspacesService::new(
        authorizer,
        metrics.clone(),
        WorkspacesConfig {
            index_dir: Some(dir.path().to_path_buf()),
            kill_switch: ks,
            ..WorkspacesConfig::default()
        },
    );

    // SA authorized only on `proj-allowed` targeting quarantined `repo-secret` in `proj-secret`
    // must get PermissionDenied before quarantine is checked, with zero quarantine metric bumps
    // and no `proj-secret` leak.
    let sa_identity = CallerIdentity {
        subject: "system:serviceaccount:ns:sa-allowed".into(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::K8sServiceAccount,
    };
    let mut sa_req = Request::new(OpenWorkspaceRequest {
        project_id: "proj-allowed".into(),
        repo_id: "repo-secret".into(),
        name: "default".into(),
        base_commit_id: String::new(),
    });
    sa_req.extensions_mut().insert(sa_identity);
    let err = svc.open_workspace(sa_req).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert!(!err.message().contains("proj-secret"), "{}", err.message());
    assert_eq!(metrics.snapshot().reconcile_kill_switch_quarantine_total, 0);

    // Unscoped caller passing wrong project_id gets FailedPrecondition BEFORE quarantine and
    // without echoing `proj-secret`.
    let err = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: "proj-allowed".into(),
            repo_id: "repo-secret".into(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(!err.message().contains("proj-secret"), "{}", err.message());
    assert_eq!(metrics.snapshot().reconcile_kill_switch_quarantine_total, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn small_hardening_fixes_regressions() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;
    use jj_server_common::v1::SquashAction;

    use super::engine::{RepoContext, author_for_identity, ensure_private_dir, run_jj_blocking};

    // 1. Randomized 0o700 default index_dir per service instance + symlink rejection.
    let store = Arc::new(CompositeStore::in_memory());
    let svc1 = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone()),
        ServerMetrics::new(),
        WorkspacesConfig::default(),
    );
    let svc2 = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone()),
        ServerMetrics::new(),
        WorkspacesConfig::default(),
    );
    assert_ne!(svc1.inner.index_dir, svc2.inner.index_dir);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(&svc1.inner.index_dir)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o700);

        let tmp = tempfile::tempdir().unwrap();
        let target = tmp.path().join("target");
        std::fs::create_dir(&target).unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o755)).unwrap();
        let link = tmp.path().join("link");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert_eq!(
            ensure_private_dir(&link, "test symlink")
                .unwrap_err()
                .code(),
            Code::Internal
        );
        let target_mode = std::fs::metadata(&target).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            target_mode, 0o755,
            "symlink target permissions must not be changed"
        );
    }

    // 2. author_for_identity sanitizes <, >, \r, \n.
    let dirty = CallerIdentity {
        subject: "alice<evil>\r\n".into(),
        actor_uid: None,
        actor_name: Some("act<or>\n".into()),
        atespace: Some("ns\r>".into()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };
    let (name, email) = author_for_identity(Some(&dirty));
    assert_eq!(name, "actor");
    assert_eq!(email, "actor@ns.actors.jj-server.local");
    let dirty_user = CallerIdentity {
        subject: "<>\r\n".into(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::OidcUser,
    };
    let (uname, uemail) = author_for_identity(Some(&dirty_user));
    assert_eq!(uname, "jj-server");
    assert_eq!(uemail, "jj-server@users.jj-server.local");

    // 3. RunActions caps actions.len() at 256, Query rejects max_bytes < 0.
    let h = harness(store);
    let project = unique("proj-small");
    let repo = unique("repo-small");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    let too_many: Vec<Action> = (0..257)
        .map(|_| act(action::Action::New(NewAction::default())))
        .collect();
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: too_many,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: -1,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // 4. Squash of an empty described source commit preserves its description when abandoned.
    h.run(
        &ws,
        0,
        vec![act(action::Action::Commit(CommitAction {
            message: "dest desc".into(),
            paths: vec![],
        }))],
    )
    .await;
    h.run(
        &ws,
        0,
        vec![
            act(action::Action::Describe(DescribeAction {
                revision: "@".into(),
                message: "empty source desc".into(),
            })),
            act(action::Action::Squash(SquashAction {
                sources: vec!["@".into()],
                destination: "@-".into(),
                message: String::new(),
                keep_emptied: false,
                paths: vec![],
            })),
        ],
    )
    .await;
    let show = h.query(&ws, 0, "show", &["@-", "--no-patch"]).await;
    assert!(show.contains("dest desc"), "{show}");
    assert!(show.contains("empty source desc"), "{show}");

    // 5. DiffFormatMode::Stat guards binary blobs with `| Bin`.
    let ctx = RepoContext {
        store: h.store.clone(),
        project_id: project,
        repo_id: repo,
        identity: None,
        index_root: h._index_dir.path().to_path_buf(),
        kill_switch: crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        metrics: ServerMetrics::new(),
    };
    let bin_commit = run_jj_blocking(move || async move {
        let loaded = ctx.load_at_single_head().await?;
        let mut tx = loaded.start_transaction();
        let jj_store = tx.repo().store().clone();
        let p = RepoPath::from_internal_string("image.bin").unwrap();
        let binary: &[u8] = &[0x00, 0x01, 0x02, 0xff, 0x00, b'A'];
        let fid = jj_store.write_file(p, &mut &binary[..]).await.unwrap();
        let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
            jj_store.clone(),
            jj_store.empty_tree_id().clone(),
        ));
        builder.set_or_remove(
            p.to_owned(),
            Some(TreeValue::File {
                id: fid,
                executable: false,
                copy_id: jj_lib::backend::CopyId::placeholder(),
            }),
        );
        let tree = builder.write_tree().await.unwrap();
        let c = tx
            .repo_mut()
            .new_commit(vec![jj_store.root_commit_id().clone()], tree)
            .set_description("add binary")
            .write()
            .await
            .unwrap();
        let hex = jj_lib::object_id::ObjectId::hex(c.id());
        tx.commit("seed binary").await.unwrap();
        Ok(hex)
    })
    .await
    .unwrap();
    let stat = h
        .query(&ws, 0, "diff", &["-r", &bin_commit, "--stat"])
        .await;
    assert!(stat.contains("image.bin | Bin"), "{stat}");
}

struct CountingBlobStore {
    inner: Arc<MemoryBlobStore>,
    read_ids: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
}

impl CountingBlobStore {
    fn new() -> (Self, Arc<std::sync::Mutex<Vec<Vec<u8>>>>) {
        let read_ids = Arc::new(std::sync::Mutex::new(Vec::new()));
        (
            Self {
                inner: Arc::new(MemoryBlobStore::new()),
                read_ids: read_ids.clone(),
            },
            read_ids,
        )
    }
}

#[async_trait::async_trait]
impl BlobStore for CountingBlobStore {
    fn location_id(&self) -> &str {
        self.inner.location_id()
    }

    async fn put_blob(&self, blob_id: &[u8], data: bytes::Bytes) -> crate::store::StoreResult<()> {
        self.inner.put_blob(blob_id, data).await
    }

    async fn get_blob(&self, blob_id: &[u8]) -> crate::store::StoreResult<Option<bytes::Bytes>> {
        self.read_ids.lock().unwrap().push(blob_id.to_vec());
        self.inner.get_blob(blob_id).await
    }

    async fn get_blob_range(
        &self,
        blob_id: &[u8],
        offset: u64,
        length: Option<u64>,
    ) -> crate::store::StoreResult<Option<bytes::Bytes>> {
        self.read_ids.lock().unwrap().push(blob_id.to_vec());
        self.inner.get_blob_range(blob_id, offset, length).await
    }

    async fn get_blob_range_with_record(
        &self,
        record: &crate::store::BlobRecord,
        offset: u64,
        length: Option<u64>,
    ) -> crate::store::StoreResult<Option<bytes::Bytes>> {
        self.read_ids.lock().unwrap().push(record.blob_id.clone());
        self.inner
            .get_blob_range_with_record(record, offset, length)
            .await
    }

    async fn get_blob_range_stream(
        self: Arc<Self>,
        record: crate::store::BlobRecord,
        offset: u64,
        length: Option<u64>,
    ) -> crate::store::StoreResult<
        Option<tokio::sync::mpsc::Receiver<crate::store::StoreResult<bytes::Bytes>>>,
    > {
        self.read_ids.lock().unwrap().push(record.blob_id.clone());
        self.inner
            .clone()
            .get_blob_range_stream(record, offset, length)
            .await
    }
}

struct CountingCommitLookupMeta {
    inner: crate::store::MemoryMetadataStore,
    commit_lookups: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
}

impl CountingCommitLookupMeta {
    fn new() -> (Self, Arc<std::sync::Mutex<Vec<Vec<u8>>>>) {
        let commit_lookups = Arc::new(std::sync::Mutex::new(Vec::new()));
        (
            Self {
                inner: crate::store::MemoryMetadataStore::new(),
                commit_lookups: commit_lookups.clone(),
            },
            commit_lookups,
        )
    }
}

#[async_trait::async_trait]
impl MetadataStore for CountingCommitLookupMeta {
    fn backend_name(&self) -> &'static str {
        "counting_memory"
    }
    async fn register_project(&self, p: &str, n: Option<&str>) -> crate::store::StoreResult<()> {
        self.inner.register_project(p, n).await
    }
    async fn is_project_registered(&self, p: &str) -> crate::store::StoreResult<bool> {
        self.inner.is_project_registered(p).await
    }
    async fn get_repo_project_id(&self, r: &str) -> crate::store::StoreResult<Option<String>> {
        self.inner.get_repo_project_id(r).await
    }
    async fn get_repo_project_and_op_heads(
        &self,
        r: &str,
    ) -> crate::store::StoreResult<(String, Vec<crate::store::OpId>)> {
        self.inner.get_repo_project_and_op_heads(r).await
    }
    async fn register_repo_in_project(
        &self,
        r: &str,
        p: &str,
        n: Option<&str>,
    ) -> crate::store::StoreResult<String> {
        self.inner.register_repo_in_project(r, p, n).await
    }
    async fn delete_repository(
        &self,
        r: &str,
        ep: Option<&str>,
    ) -> crate::store::StoreResult<bool> {
        self.inner.delete_repository(r, ep).await
    }
    async fn get_commit(
        &self,
        p: &str,
        cid: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::backend::Commit>> {
        self.commit_lookups.lock().unwrap().push(cid.to_vec());
        self.inner.get_commit(p, cid).await
    }
    async fn get_commit_generation(
        &self,
        p: &str,
        cid: &[u8],
    ) -> crate::store::StoreResult<Option<u64>> {
        self.inner.get_commit_generation(p, cid).await
    }
    async fn put_commit(
        &self,
        p: &str,
        cid: &[u8],
        c: &jj_server_common::backend::Commit,
        g: u64,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_commit(p, cid, c, g).await
    }
    async fn list_commit_ids(
        &self,
        p: &str,
        after: Option<&[u8]>,
        limit: usize,
    ) -> crate::store::StoreResult<Vec<crate::store::CommitId>> {
        self.inner.list_commit_ids(p, after, limit).await
    }
    async fn current_commit_watermark(&self, p: &str) -> crate::store::StoreResult<Vec<u8>> {
        self.inner.current_commit_watermark(p).await
    }
    async fn list_commit_ids_since(
        &self,
        p: &str,
        since: &[u8],
        limit: usize,
    ) -> crate::store::StoreResult<(Vec<crate::store::CommitId>, Vec<u8>, bool)> {
        self.inner.list_commit_ids_since(p, since, limit).await
    }
    async fn resolve_commit_id_prefix(
        &self,
        p: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::CommitId>> {
        self.inner.resolve_commit_id_prefix(p, min_id, max_id).await
    }
    async fn get_tree(
        &self,
        p: &str,
        tid: &[u8],
    ) -> crate::store::StoreResult<Option<Vec<jj_server_common::backend::TreeEntry>>> {
        self.inner.get_tree(p, tid).await
    }
    async fn put_tree(
        &self,
        p: &str,
        tid: &[u8],
        e: &[jj_server_common::backend::TreeEntry],
    ) -> crate::store::StoreResult<()> {
        self.inner.put_tree(p, tid, e).await
    }
    async fn find_existing_trees(
        &self,
        p: &str,
        tids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashSet<Vec<u8>>> {
        self.inner.find_existing_trees(p, tids).await
    }
    async fn get_symlink(&self, p: &str, sid: &[u8]) -> crate::store::StoreResult<Option<String>> {
        self.inner.get_symlink(p, sid).await
    }
    async fn put_symlink(&self, p: &str, sid: &[u8], t: &str) -> crate::store::StoreResult<()> {
        self.inner.put_symlink(p, sid, t).await
    }
    async fn find_existing_symlinks(
        &self,
        p: &str,
        sids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashSet<Vec<u8>>> {
        self.inner.find_existing_symlinks(p, sids).await
    }
    async fn get_blob_record(
        &self,
        p: &str,
        bid: &[u8],
    ) -> crate::store::StoreResult<Option<crate::store::BlobRecord>> {
        self.inner.get_blob_record(p, bid).await
    }
    async fn get_blob_sizes_batch(
        &self,
        p: &str,
        bids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashMap<Vec<u8>, u64>> {
        self.inner.get_blob_sizes_batch(p, bids).await
    }
    async fn get_global_blob_record(
        &self,
        bid: &[u8],
    ) -> crate::store::StoreResult<Option<crate::store::BlobRecord>> {
        self.inner.get_global_blob_record(bid).await
    }
    async fn put_blob_record(
        &self,
        p: &str,
        rec: &crate::store::BlobRecord,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_blob_record(p, rec).await
    }
    async fn add_blob_replica_location(
        &self,
        bid: &[u8],
        loc: &str,
    ) -> crate::store::StoreResult<()> {
        self.inner.add_blob_replica_location(bid, loc).await
    }
    async fn get_operation(
        &self,
        r: &str,
        oid: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::Operation>> {
        self.inner.get_operation(r, oid).await
    }
    async fn get_operation_for_project(
        &self,
        r: &str,
        ep: &str,
        oid: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::Operation>> {
        self.inner.get_operation_for_project(r, ep, oid).await
    }
    async fn put_operation(
        &self,
        r: &str,
        oid: &[u8],
        op: &jj_server_common::op_store::Operation,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_operation(r, oid, op).await
    }
    async fn put_operation_for_project(
        &self,
        r: &str,
        ep: &str,
        oid: &[u8],
        op: &jj_server_common::op_store::Operation,
        req_deps: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_operation_for_project(r, ep, oid, op, req_deps)
            .await
    }
    async fn resolve_operation_id_prefix(
        &self,
        r: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .resolve_operation_id_prefix(r, min_id, max_id)
            .await
    }
    async fn resolve_operation_id_prefix_for_project(
        &self,
        r: &str,
        ep: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .resolve_operation_id_prefix_for_project(r, ep, min_id, max_id)
            .await
    }
    async fn get_view(
        &self,
        r: &str,
        vid: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::View>> {
        self.inner.get_view(r, vid).await
    }
    async fn get_view_for_project(
        &self,
        r: &str,
        ep: &str,
        vid: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::View>> {
        self.inner.get_view_for_project(r, ep, vid).await
    }
    async fn has_view_for_project(
        &self,
        r: &str,
        ep: &str,
        vid: &[u8],
    ) -> crate::store::StoreResult<bool> {
        self.inner.has_view_for_project(r, ep, vid).await
    }
    async fn put_view(
        &self,
        r: &str,
        vid: &[u8],
        v: &jj_server_common::op_store::View,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_view(r, vid, v).await
    }
    async fn put_view_for_project(
        &self,
        r: &str,
        ep: &str,
        vid: &[u8],
        v: &jj_server_common::op_store::View,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_view_for_project(r, ep, vid, v).await
    }
    async fn get_op_heads(
        &self,
        r: &str,
    ) -> crate::store::StoreResult<Option<Vec<crate::store::OpId>>> {
        self.inner.get_op_heads(r).await
    }
    async fn update_op_heads(
        &self,
        r: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner.update_op_heads(r, old_ids, new_id).await
    }
    async fn update_op_heads_for_project(
        &self,
        r: &str,
        ep: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
        req_op: bool,
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .update_op_heads_for_project(r, ep, old_ids, new_id, req_op)
            .await
    }
    async fn publish_operation_atomic(
        &self,
        r: &str,
        vid: &[u8],
        v: &jj_server_common::op_store::View,
        oid: &[u8],
        op: &jj_server_common::op_store::Operation,
        old_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .publish_operation_atomic(r, vid, v, oid, op, old_ids)
            .await
    }
    async fn publish_operation_for_project(
        &self,
        r: &str,
        ep: &str,
        vid: &[u8],
        v: &jj_server_common::op_store::View,
        oid: &[u8],
        op: &jj_server_common::op_store::Operation,
        old_ids: &[Vec<u8>],
        req_deps: bool,
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .publish_operation_for_project(r, ep, vid, v, oid, op, old_ids, req_deps)
            .await
    }
    async fn compare_and_swap_op_heads(
        &self,
        r: &str,
        expected: &[Vec<u8>],
        new_id: &[u8],
    ) -> crate::store::StoreResult<()> {
        self.inner
            .compare_and_swap_op_heads(r, expected, new_id)
            .await
    }
    async fn update_op_heads_cas_for_project(
        &self,
        r: &str,
        ep: &str,
        expected: &[Vec<u8>],
        new_id: &[u8],
        req_op: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .update_op_heads_cas_for_project(r, ep, expected, new_id, req_op)
            .await
    }
    async fn get_workspace(
        &self,
        r: &str,
        ws: &str,
    ) -> crate::store::StoreResult<Option<jj_server_common::workspace::WorkspaceState>> {
        self.inner.get_workspace(r, ws).await
    }
    async fn get_repo_project_and_workspace(
        &self,
        r: &str,
        ws: &str,
    ) -> crate::store::StoreResult<
        Option<(String, Option<jj_server_common::workspace::WorkspaceState>)>,
    > {
        self.inner.get_repo_project_and_workspace(r, ws).await
    }
    async fn put_workspace_cas(
        &self,
        ws: &jj_server_common::workspace::WorkspaceState,
        exp: Option<&[u8]>,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_workspace_cas(ws, exp).await
    }
    async fn put_workspace_cas_for_project(
        &self,
        ep: &str,
        ws: &jj_server_common::workspace::WorkspaceState,
        exp: Option<&[u8]>,
        req_op: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_workspace_cas_for_project(ep, ws, exp, req_op)
            .await
    }
    async fn list_workspaces(
        &self,
        r: &str,
    ) -> crate::store::StoreResult<Vec<jj_server_common::workspace::WorkspaceState>> {
        self.inner.list_workspaces(r).await
    }
    async fn list_workspaces_page_for_project(
        &self,
        r: &str,
        ep: &str,
        after: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> crate::store::StoreResult<(Vec<jj_server_common::workspace::WorkspaceState>, bool)> {
        self.inner
            .list_workspaces_page_for_project(r, ep, after, limit, max_bytes)
            .await
    }
    async fn delete_workspace(&self, r: &str, ws: &str) -> crate::store::StoreResult<bool> {
        self.inner.delete_workspace(r, ws).await
    }
    async fn delete_workspace_for_project(
        &self,
        r: &str,
        ep: &str,
        ws: &str,
    ) -> crate::store::StoreResult<bool> {
        self.inner.delete_workspace_for_project(r, ep, ws).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_diff_rejects_oversized_file_and_conflict_without_reading_blobs() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merge::Merge;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;

    use super::engine::{RepoContext, run_jj_blocking};
    use super::snapshot::diff_trees_to_changes;
    use crate::store::{CompositeStoreConfig, MemoryMetadataStore};

    let (blobs, read_ids) = CountingBlobStore::new();
    let store = Arc::new(CompositeStore::with_config(
        Arc::new(MemoryMetadataStore::new()),
        Arc::new(blobs),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            ..Default::default()
        },
    ));
    let h = harness(store.clone());
    let project = unique("proj-snap-size");
    let repo = unique("repo-snap-size");
    h.open(&project, &repo, "").await;

    let ctx = RepoContext {
        store: store.clone(),
        project_id: project,
        repo_id: repo,
        identity: None,
        index_root: h._index_dir.path().to_path_buf(),
        kill_switch: crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        metrics: ServerMetrics::new(),
    };
    let read_ids_worker = read_ids.clone();
    run_jj_blocking(move || async move {
        let loaded = ctx.load_at_single_head().await?;
        let jj_store = loaded.store().clone();
        let empty = MergedTree::resolved(jj_store.clone(), jj_store.empty_tree_id().clone());
        let p = RepoPath::from_internal_string("big.txt").unwrap();

        let make_tree = |content: Vec<u8>| {
            let jj_store = jj_store.clone();
            async move {
                let fid = jj_store
                    .write_file(p, &mut content.as_slice())
                    .await
                    .unwrap();
                let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
                    jj_store.clone(),
                    jj_store.empty_tree_id().clone(),
                ));
                builder.set_or_remove(
                    p.to_owned(),
                    Some(TreeValue::File {
                        id: fid,
                        executable: false,
                        copy_id: jj_lib::backend::CopyId::placeholder(),
                    }),
                );
                builder.write_tree().await.unwrap()
            }
        };

        let oversized_left = make_tree(vec![b'A'; 500]).await;
        let oversized_right = make_tree(vec![b'B'; 500]).await;
        let conflict_tree = MergedTree::new(
            jj_store.clone(),
            Merge::from_vec(vec![
                oversized_left.tree_ids().as_resolved().unwrap().clone(),
                jj_store.empty_tree_id().clone(),
                oversized_right.tree_ids().as_resolved().unwrap().clone(),
            ]),
            jj_lib::conflict_labels::ConflictLabels::unlabeled(),
        );

        // Oversized single file must fail fast via metadata size check with ZERO blob reads.
        read_ids_worker.lock().unwrap().clear();
        let err = diff_trees_to_changes(&jj_store, &empty, &oversized_left, 256, 100)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert!(
            read_ids_worker.lock().unwrap().is_empty(),
            "oversized file must be rejected before reading BlobStore"
        );

        // Oversized FileConflict must fail fast via metadata size check with ZERO blob reads.
        read_ids_worker.lock().unwrap().clear();
        let err = diff_trees_to_changes(&jj_store, &empty, &conflict_tree, 256, 100)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert!(
            read_ids_worker.lock().unwrap().is_empty(),
            "oversized FileConflict must be rejected before reading BlobStore"
        );

        // Conflict whose individual sides fit under max_bytes but whose materialized output
        // exceeds max_bytes also fails with ResourceExhausted.
        let med_left = make_tree(vec![b'L'; 180]).await;
        let med_right = make_tree(vec![b'R'; 180]).await;
        let med_conflict = MergedTree::new(
            jj_store.clone(),
            Merge::from_vec(vec![
                med_left.tree_ids().as_resolved().unwrap().clone(),
                jj_store.empty_tree_id().clone(),
                med_right.tree_ids().as_resolved().unwrap().clone(),
            ]),
            jj_lib::conflict_labels::ConflictLabels::unlabeled(),
        );
        let err = diff_trees_to_changes(&jj_store, &empty, &med_conflict, 256, 100)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);

        // Small FileConflict within budget materializes with conflict markers.
        let small_left = make_tree(b"left\n".to_vec()).await;
        let small_right = make_tree(b"right\n".to_vec()).await;
        let small_conflict = MergedTree::new(
            jj_store.clone(),
            Merge::from_vec(vec![
                small_left.tree_ids().as_resolved().unwrap().clone(),
                jj_store.empty_tree_id().clone(),
                small_right.tree_ids().as_resolved().unwrap().clone(),
            ]),
            jj_lib::conflict_labels::ConflictLabels::unlabeled(),
        );
        let ok = diff_trees_to_changes(&jj_store, &empty, &small_conflict, 512, 100)
            .await
            .unwrap();
        assert_eq!(ok.len(), 1);
        let text = String::from_utf8_lossy(&ok[0].content);
        assert!(text.contains("<<<<<<<"), "{text}");
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_diff_caps_oversized_files_and_cumulative_input_bytes_without_reading_excess_blobs() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::ref_name::WorkspaceName;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;

    use super::engine::{RepoContext, run_jj_blocking};
    use super::query::{DiffInputBudget, ParsedQuery};
    use crate::store::{CompositeStoreConfig, MemoryMetadataStore};

    let (blobs, read_ids) = CountingBlobStore::new();
    let store = Arc::new(CompositeStore::with_config(
        Arc::new(MemoryMetadataStore::new()),
        Arc::new(blobs),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            ..Default::default()
        },
    ));
    let h = harness(store.clone());
    let project = unique("proj-qdiff-cap");
    let repo = unique("repo-qdiff-cap");
    h.open(&project, &repo, "").await;

    let ctx = RepoContext {
        store: store.clone(),
        project_id: project,
        repo_id: repo,
        identity: None,
        index_root: h._index_dir.path().to_path_buf(),
        kill_switch: crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        metrics: ServerMetrics::new(),
    };
    let read_ids_worker = read_ids.clone();
    run_jj_blocking(move || async move {
        let loaded = ctx.load_at_single_head().await?;
        let mut tx = loaded.start_transaction();
        let jj_store = tx.repo().store().clone();
        let ws_name = WorkspaceName::new("main");
        let root_id = jj_store.root_commit_id().clone();

        let write_files = |entries: &[(&str, Vec<u8>)]| {
            let jj_store = jj_store.clone();
            let owned: Vec<(String, Vec<u8>)> = entries
                .iter()
                .map(|(k, v)| ((*k).to_string(), v.clone()))
                .collect();
            async move {
                let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
                    jj_store.clone(),
                    jj_store.empty_tree_id().clone(),
                ));
                let mut fids = std::collections::HashMap::new();
                for (name, data) in owned {
                    let p = RepoPath::from_internal_string(&name).unwrap().to_owned();
                    let fid = jj_store.write_file(&p, &mut data.as_slice()).await.unwrap();
                    fids.insert(name, fid.as_bytes().to_vec());
                    builder.set_or_remove(
                        p,
                        Some(TreeValue::File {
                            id: fid,
                            executable: false,
                            copy_id: jj_lib::backend::CopyId::placeholder(),
                        }),
                    );
                }
                (builder.write_tree().await.unwrap(), fids)
            }
        };

        let (t1, fids1) = write_files(&[
            ("a_small.txt", format!("{}\n", "a".repeat(99)).into_bytes()),
            ("b_huge.txt", format!("{}\n", "B".repeat(599)).into_bytes()),
            ("c_small.txt", format!("{}\n", "c".repeat(99)).into_bytes()),
        ])
        .await;
        let c1 = tx
            .repo_mut()
            .new_commit(vec![root_id], t1)
            .set_description("commit 1")
            .write()
            .await
            .unwrap();
        let (t2, fids2) = write_files(&[
            ("d_small.txt", format!("{}\n", "d".repeat(99)).into_bytes()),
            ("e_small.txt", format!("{}\n", "e".repeat(99)).into_bytes()),
        ])
        .await;
        let c2 = tx
            .repo_mut()
            .new_commit(vec![c1.id().clone()], t2)
            .set_description("commit 2")
            .write()
            .await
            .unwrap();
        let published = tx.commit("seed diff cap commits").await.unwrap();
        let wc_id = published.view().get_wc_commit_id(ws_name).unwrap().clone();
        let wc = published.store().get_commit_async(&wc_id).await.unwrap();

        let huge_fid = &fids1["b_huge.txt"];
        let d_fid = &fids2["d_small.txt"];
        let e_fid = &fids2["e_small.txt"];

        // 1. Per-side cap (256 bytes) skips `b_huge.txt` without reading its blob in both
        // GitUnified and Stat modes, while still diffing `a_small.txt` and `c_small.txt`.
        for (extra_args, expected_marker) in [
            (vec!["-r".into(), c1.id().hex()], "File too large to diff"),
            (
                vec!["-r".into(), c1.id().hex(), "--stat".into()],
                "b_huge.txt | (too large to diff)",
            ),
        ] {
            read_ids_worker.lock().unwrap().clear();
            let parsed = ParsedQuery::parse("diff", &extra_args, 65_536)?;
            let res = parsed
                .execute_with_diff_budget(
                    published.as_ref(),
                    ws_name,
                    &wc,
                    DiffInputBudget::new(256, 250),
                )
                .await?;
            assert!(
                !res.truncated,
                "single oversized file should not exhaust total budget"
            );
            assert!(res.output.contains("a_small.txt"), "{}", res.output);
            assert!(res.output.contains(expected_marker), "{}", res.output);
            assert!(res.output.contains("c_small.txt"), "{}", res.output);
            let reads = read_ids_worker.lock().unwrap().clone();
            assert!(
                !reads.contains(huge_fid),
                "oversized blob must never be read from BlobStore"
            );
        }

        // 2. Cumulative per-RPC input budget (250 bytes) across multiple commits stops before
        // reading `d_small.txt` / `e_small.txt` and marks `truncated = true` in both modes.
        let range = format!("{}|{}", c1.id().hex(), c2.id().hex());
        for extra_args in [
            vec!["-r".into(), range.clone()],
            vec!["-r".into(), range, "--stat".into()],
        ] {
            read_ids_worker.lock().unwrap().clear();
            let parsed = ParsedQuery::parse("diff", &extra_args, 65_536)?;
            let res = parsed
                .execute_with_diff_budget(
                    published.as_ref(),
                    ws_name,
                    &wc,
                    DiffInputBudget::new(256, 250),
                )
                .await?;
            assert!(
                res.truncated,
                "cumulative input cap must set truncated=true"
            );
            assert!(
                res.output.contains("input byte limit exceeded"),
                "{}",
                res.output
            );
            let reads = read_ids_worker.lock().unwrap().clone();
            assert!(!reads.contains(huge_fid), "huge blob must never be read");
            assert!(
                !reads.contains(d_fid) && !reads.contains(e_fid),
                "blobs past cumulative diff-input budget must never be read"
            );
        }

        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreign_commit_scan_caps_candidates_and_query_skips_non_revset_args() {
    use super::revset_eval::MAX_FOREIGN_COMMIT_CANDIDATES;

    let (meta, lookups) = CountingCommitLookupMeta::new();
    let store = Arc::new(CompositeStore::new(
        Arc::new(meta),
        Arc::new(MemoryBlobStore::new()),
    ));
    let h = harness(store);
    let project = unique("proj-scan-cap");
    let repo = unique("repo-scan-cap");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    let fake_hex = |i: usize| format!("{i:040x}");
    let fake_bytes = |i: usize| hex::decode(fake_hex(i)).unwrap();

    // 1. Unsupported Query command is rejected BEFORE scanning args for foreign commits.
    lookups.lock().unwrap().clear();
    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "unsupported-cmd".into(),
            args: (1..=10).map(fake_hex).collect(),
            max_bytes: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(
        lookups.lock().unwrap().is_empty(),
        "unsupported command must not trigger any commit lookups"
    );

    // 2. Non-revset commands (`status`, `op log`) and non-revset args (paths, `--template`)
    // must NOT trigger foreign-commit DB lookups.
    let f1 = fake_hex(1001);
    let f2 = fake_hex(1002);
    let f3 = fake_hex(1003);
    let f4 = fake_hex(1004);
    let f5 = fake_hex(1005);
    let f6 = fake_hex(1006);
    let f7 = fake_hex(1007);
    let watched: std::collections::HashSet<Vec<u8>> = [1001, 1002, 1003, 1004, 1005, 1006, 1007]
        .into_iter()
        .map(fake_bytes)
        .collect();

    lookups.lock().unwrap().clear();
    for (cmd, args) in [
        ("status", vec![f1.clone()]),
        ("op", vec!["log".into(), f2.clone()]),
        ("diff", vec!["--summary".into(), f3.clone()]),
        ("diff", vec!["--".into(), f4.clone()]),
        (
            "log",
            vec!["-T".into(), f5.clone(), "--".into(), f6.clone()],
        ),
        ("resolve", vec![f7.clone()]),
    ] {
        h.svc
            .query(Request::new(QueryRequest {
                workspace_id: ws.clone(),
                min_seq: 0,
                command: cmd.into(),
                args,
                max_bytes: 0,
            }))
            .await
            .unwrap_or_else(|e| panic!("query {cmd} failed: {e}"));
    }
    let hit_watched: Vec<_> = lookups
        .lock()
        .unwrap()
        .iter()
        .filter(|id| watched.contains(*id))
        .cloned()
        .collect();
    assert!(
        hit_watched.is_empty(),
        "non-revset Query commands/args triggered foreign-commit DB lookups: {hit_watched:?}"
    );

    // 3. Query revset exceeding MAX_FOREIGN_COMMIT_CANDIDATES fails with INVALID_ARGUMENT and
    // stops DB lookups at the cap.
    let too_many_expr = (1..=(MAX_FOREIGN_COMMIT_CANDIDATES + 20))
        .map(|i| fake_hex(2000 + i))
        .collect::<Vec<_>>()
        .join("|");
    lookups.lock().unwrap().clear();
    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "revset".into(),
            args: vec![too_many_expr],
            max_bytes: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let looked_up_fakes: std::collections::HashSet<Vec<u8>> = lookups
        .lock()
        .unwrap()
        .iter()
        .filter(|id| id.starts_with(&[0u8; 16]))
        .cloned()
        .collect();
    assert!(
        looked_up_fakes.len() <= MAX_FOREIGN_COMMIT_CANDIDATES,
        "lookups exceeded cap: {}",
        looked_up_fakes.len()
    );

    // 4. Multi-action RunActions enforces the candidate cap cumulatively across actions.
    let half = MAX_FOREIGN_COMMIT_CANDIDATES / 2 + 5;
    let first_half: Vec<String> = (0..half).map(|i| fake_hex(5000 + i)).collect();
    let second_half: Vec<String> = (0..half).map(|i| fake_hex(6000 + i)).collect();
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws,
            min_seq: 0,
            actions: vec![
                act(action::Action::New(NewAction {
                    parent_revisions: first_half,
                    message: "batch 1".into(),
                    no_edit: true,
                })),
                act(action::Action::New(NewAction {
                    parent_revisions: second_half,
                    message: "batch 2".into(),
                    no_edit: true,
                })),
            ],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[test]
fn backend_status_and_revset_errors_unwrap_all_transparent_jj_lib_wrappers() {
    use jj_lib::backend::{BackendError, FileId};
    use jj_lib::default_index::DefaultIndexStoreError;
    use jj_lib::diff_presentation::unified::UnifiedDiffError;
    use jj_lib::evolution::WalkPredecessorsError;
    use jj_lib::index::IndexError;
    use jj_lib::op_store::OpStoreError;
    use jj_lib::op_walk::OpsetEvaluationError;
    use jj_lib::repo::RepoLoaderError;
    use jj_lib::repo_path::RepoPathBuf;
    use jj_lib::revset::{RevsetEvaluationError, RevsetResolutionError};

    use super::engine::backend_status;
    use super::revset_eval::{revset_evaluation_status, revset_resolution_status};
    use crate::jj_lib_adapters::OpWalkCapExceeded;
    use crate::store::StoreError;

    // DefaultIndexStoreError::OpStore
    let dise_deadline = DefaultIndexStoreError::OpStore(OpStoreError::Other(Box::new(
        StoreError::DeadlineExceeded("op read timeout".into()),
    )));
    assert_eq!(
        backend_status("index", dise_deadline).code(),
        Code::DeadlineExceeded
    );
    let dise_cap =
        DefaultIndexStoreError::OpStore(OpStoreError::Other(Box::new(OpWalkCapExceeded {
            limit: 10,
        })));
    assert_eq!(
        backend_status("index", dise_cap).code(),
        Code::ResourceExhausted
    );

    // UnifiedDiffError::Backend
    let ude_unavail = UnifiedDiffError::Backend(BackendError::Other(Box::new(
        StoreError::Unavailable("blob store down".into()),
    )));
    assert_eq!(
        backend_status("diff", ude_unavail).code(),
        Code::Unavailable
    );
    let ude_not_found = UnifiedDiffError::Backend(BackendError::ObjectNotFound {
        object_type: "file".into(),
        hash: "ab".repeat(20),
        source: None,
    });
    assert_eq!(backend_status("diff", ude_not_found).code(), Code::NotFound);

    // WalkPredecessorsError::{Backend, OpStore}
    let wpe_deadline = WalkPredecessorsError::Backend(BackendError::Other(Box::new(
        StoreError::DeadlineExceeded("commit fetch timeout".into()),
    )));
    assert_eq!(
        backend_status("evolog", wpe_deadline).code(),
        Code::DeadlineExceeded
    );
    let wpe_cap =
        WalkPredecessorsError::OpStore(OpStoreError::Other(Box::new(OpWalkCapExceeded {
            limit: 5,
        })));
    assert_eq!(
        backend_status("evolog", wpe_cap).code(),
        Code::ResourceExhausted
    );
    let wpe_not_found = WalkPredecessorsError::OpStore(OpStoreError::ObjectNotFound {
        object_type: "operation".into(),
        hash: "cd".repeat(16),
        source: None,
    });
    assert_eq!(
        backend_status("evolog", wpe_not_found).code(),
        Code::NotFound
    );

    // Streaming io::Error::other(StoreError) inside BackendError::ReadFile
    let stream_io_err = BackendError::ReadFile {
        path: RepoPathBuf::from_internal_string("a.txt").unwrap(),
        id: FileId::from_bytes(&[0x11; 20]),
        source: Box::new(std::io::Error::other(StoreError::Unavailable(
            "stream blip".into(),
        ))),
    };
    assert_eq!(
        backend_status("read file", stream_io_err).code(),
        Code::Unavailable
    );

    // RevsetResolutionError::{Backend, Other} -> backend_status before InvalidArgument fallback
    assert_eq!(
        revset_resolution_status(
            "r",
            RevsetResolutionError::Backend(BackendError::Other(Box::new(
                StoreError::DeadlineExceeded("timeout".into())
            )))
        )
        .code(),
        Code::DeadlineExceeded
    );
    assert_eq!(
        revset_resolution_status(
            "r",
            RevsetResolutionError::Other(Box::new(OpsetEvaluationError::OpStore(
                OpStoreError::Other(Box::new(StoreError::Unavailable("op down".into())))
            )))
        )
        .code(),
        Code::Unavailable
    );
    assert_eq!(
        revset_resolution_status(
            "r",
            RevsetResolutionError::Other(Box::new(RepoLoaderError::OpStore(OpStoreError::Other(
                Box::new(OpWalkCapExceeded { limit: 7 })
            ))))
        )
        .code(),
        Code::ResourceExhausted
    );
    let host_io_res = revset_resolution_status(
        "r",
        RevsetResolutionError::Other(Box::new(std::io::Error::other("/secret/index/path"))),
    );
    assert_eq!(host_io_res.code(), Code::Internal);
    assert!(!host_io_res.message().contains("/secret/index/path"));
    assert_eq!(
        revset_resolution_status(
            "r",
            RevsetResolutionError::NoSuchRevision {
                name: "nope".into(),
                candidates: vec![],
            }
        )
        .code(),
        Code::InvalidArgument
    );

    // RevsetEvaluationError::{Backend, Other} -> backend_status before InvalidArgument fallback
    assert_eq!(
        revset_evaluation_status(
            "e",
            RevsetEvaluationError::Backend(BackendError::Other(Box::new(StoreError::Unavailable(
                "down".into()
            ))))
        )
        .code(),
        Code::Unavailable
    );
    assert_eq!(
        revset_evaluation_status(
            "e",
            RevsetEvaluationError::Other(Box::new(IndexError::Other(Box::new(
                StoreError::DeadlineExceeded("idx timeout".into())
            ))))
        )
        .code(),
        Code::DeadlineExceeded
    );
    assert_eq!(
        revset_evaluation_status(
            "e",
            RevsetEvaluationError::Other(Box::new(OpWalkCapExceeded { limit: 42 }))
        )
        .code(),
        Code::ResourceExhausted
    );
    assert_eq!(
        revset_evaluation_status(
            "e",
            RevsetEvaluationError::Other(
                "The revset has more than the expected 1 revisions".into()
            )
        )
        .code(),
        Code::InvalidArgument
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_actions_diff_cap_exceeded_does_not_publish_or_mutate_workspace_table() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;
    use jj_server_common::v1::EditAction;

    use super::engine::{RepoContext, run_jj_blocking};

    let store = Arc::new(CompositeStore::in_memory());
    let dir = tempfile::tempdir().unwrap();
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone()),
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: Some(dir.path().to_path_buf()),
            max_message_bytes: 256,
            ..WorkspacesConfig::default()
        },
    );
    let project = unique("proj-prepub");
    let repo = unique("repo-prepub");
    let opened = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            name: "main".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();

    let ctx = RepoContext {
        store: store.clone(),
        project_id: project,
        repo_id: repo.clone(),
        identity: None,
        index_root: dir.path().to_path_buf(),
        kill_switch: crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        metrics: ServerMetrics::new(),
    };
    let big_commit_hex = run_jj_blocking(move || async move {
        let loaded = ctx.load_at_single_head().await?;
        let mut tx = loaded.start_transaction();
        let jj_store = tx.repo().store().clone();
        let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
            jj_store.clone(),
            jj_store.empty_tree_id().clone(),
        ));
        for name in ["f1.bin", "f2.bin"] {
            let p = RepoPath::from_internal_string(name).unwrap();
            let payload = vec![b'X'; 200];
            let fid = jj_store
                .write_file(p, &mut payload.as_slice())
                .await
                .unwrap();
            builder.set_or_remove(
                p.to_owned(),
                Some(TreeValue::File {
                    id: fid,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                }),
            );
        }
        let tree = builder.write_tree().await.unwrap();
        let c = tx
            .repo_mut()
            .new_commit(vec![jj_store.root_commit_id().clone()], tree)
            .set_description("big target")
            .write()
            .await
            .unwrap();
        let hex = c.id().hex();
        tx.commit("seed big target commit").await.unwrap();
        Ok(hex)
    })
    .await
    .unwrap();

    let heads_before = store.get_op_heads(&repo).await.unwrap();
    let ws_before = store.get_workspace(&repo, "main").await.unwrap();

    // Editing `@` to `big_commit_hex` requires 400 bytes of working_copy_changes (> 256 cap).
    // RunActions must return RESOURCE_EXHAUSTED BEFORE publishing or touching Workspaces.
    let err = svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: opened.workspace_id,
            min_seq: 0,
            actions: vec![act(action::Action::Edit(EditAction {
                revision: big_commit_hex,
            }))],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);
    assert_eq!(
        store.get_op_heads(&repo).await.unwrap(),
        heads_before,
        "op heads must not advance when diff_trees_to_changes fails with RESOURCE_EXHAUSTED"
    );
    assert_eq!(
        store.get_workspace(&repo, "main").await.unwrap(),
        ws_before,
        "Workspaces row must remain unchanged when diff_trees_to_changes fails"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkout_commit_scope_fail_closed_hides_foreign_project_and_noop_squash_untouched() {
    use jj_server_common::v1::SquashAction;

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project_a = unique("proj-co-a");
    let project_b = unique("proj-co-b");
    let repo_a = unique("repo-co-a");
    let opened = h.open(&project_a, &repo_a, "").await;
    h.store.register_project(&project_b, None).await.unwrap();

    // 1. Checkout fails closed when CallerKind::CommitScoped appears without CommitTokenScope.
    let mut missing_scope_req = Request::new(CheckoutRequest {
        project_id: project_a.clone(),
        repo_id: String::new(),
        from_tree_id: String::new(),
        to_commit_id: opened.wc_commit_id.clone(),
    });
    missing_scope_req.extensions_mut().insert(CallerIdentity {
        subject: "bot".into(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: true,
        kind: CallerKind::CommitScoped,
    });
    assert_eq!(
        h.svc.checkout(missing_scope_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    // 2. Non-hex Checkout with mismatched project_id must not leak the bound project_id.
    let err = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project_b,
            repo_id: repo_a,
            from_tree_id: String::new(),
            to_commit_id: "@".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(
        !err.message().contains(&project_a),
        "checkout mismatch leaked foreign project_id: {}",
        err.message()
    );

    // 3. No-op squash ("Nothing changed in squash") must not record `@` as touched.
    h.run(
        &opened.workspace_id,
        0,
        vec![act(action::Action::Commit(CommitAction {
            message: "base".into(),
            paths: vec![],
        }))],
    )
    .await;
    let noop = h
        .run(
            &opened.workspace_id,
            0,
            vec![act(action::Action::Squash(SquashAction {
                sources: vec!["@".into()],
                destination: "@-".into(),
                message: String::new(),
                keep_emptied: true,
                paths: vec![],
            }))],
        )
        .await;
    assert!(
        noop.output.contains("Nothing changed in squash"),
        "{}",
        noop.output
    );
    assert!(
        noop.touched_commit_ids.is_empty(),
        "no-op squash must not record touched_commit_ids, got {:?}",
        noop.touched_commit_ids
    );
}
