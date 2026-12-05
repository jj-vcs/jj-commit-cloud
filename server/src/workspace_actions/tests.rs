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
            inline_changes: vec![],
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
                inline_changes: vec![],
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
            inline_changes: vec![],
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
            inline_changes: vec![],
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
        inline_changes: vec![],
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
            inline_changes: vec![],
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
            inline_changes: vec![],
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
            inline_changes: vec![],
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
            inline_changes: vec![],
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
            inline_changes: vec![],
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
        inline_changes: vec![],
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
            inline_changes: vec![],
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
            inline_changes: vec![],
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
            inline_changes: vec![],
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
            inline_changes: vec![],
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
        repo_cache: Arc::new(super::engine::RepoCache::new(0)),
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
        repo_cache: Arc::new(super::engine::RepoCache::new(0)),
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
            inline_changes: vec![],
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
            inline_changes: vec![],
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
        inline_changes: vec![],
    });
    ra_req.extensions_mut().insert(alice.clone());
    assert_eq!(
        svc.run_actions(ra_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    let mut close_req = Request::new(CloseWorkspaceRequest {
        workspace_id: "app_ns_bob/default".into(),
    });
    close_req.extensions_mut().insert(alice.clone());
    assert_eq!(
        svc.close_workspace(close_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    let mut query_req = Request::new(QueryRequest {
        workspace_id: "app_ns_bob/default".into(),
        command: "status".into(),
        args: vec![],
        min_seq: 0,
        max_bytes: 0,
        inline_changes: vec![ChangeEntry {
            path: "a.txt".into(),
            kind: ChangeKind::File as i32,
            content: b"x".to_vec(),
            ..Default::default()
        }],
    });
    query_req.extensions_mut().insert(alice);
    assert_eq!(
        svc.query(query_req).await.unwrap_err().code(),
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
        repo_cache: Arc::new(super::engine::RepoCache::new(0)),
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
                inline_changes: vec![],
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
        inline_changes: vec![],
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
        inline_changes: vec![],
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
                inline_changes: vec![],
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
            inline_changes: vec![],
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
            inline_changes: vec![],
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
            inline_changes: vec![],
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
        repo_cache: Arc::new(super::engine::RepoCache::new(0)),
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
        repo_cache: Arc::new(super::engine::RepoCache::new(0)),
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
        repo_cache: Arc::new(super::engine::RepoCache::new(0)),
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
            inline_changes: vec![],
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
            inline_changes: vec![],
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
            inline_changes: vec![],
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
            inline_changes: vec![],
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
        repo_cache: Arc::new(super::engine::RepoCache::new(0)),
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
        repo_cache: Arc::new(super::engine::RepoCache::new(0)),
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
        repo_cache: Arc::new(super::engine::RepoCache::new(0)),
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
            inline_changes: vec![],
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
                inline_changes: vec![],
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
            inline_changes: vec![],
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
            inline_changes: vec![],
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
        repo_cache: Arc::new(super::engine::RepoCache::new(0)),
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
            inline_changes: vec![],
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_tree_and_read_blob_stream_and_enforce_commit_token_scope() {
    use bytes::Bytes;
    use jj_server_common::backend::{TreeEntry, TreeValue, tree_value};
    use jj_server_common::v1::{ReadBlobRequest, ReadTreeRequest, TreeEntryKind};
    use tokio_stream::StreamExt as _;

    use crate::auth::{CommitTokenAuthority, CommitTokenScope};
    use crate::hash_utils::{compute_git_tree_hash, try_compute_git_blob_hash};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-rt");
    h.store.register_project(&project, None).await.unwrap();

    let payload = b"hello ranged blob world!\n";
    let blob_id = try_compute_git_blob_hash(payload).unwrap();
    h.store
        .put_file(&project, &blob_id, Bytes::from_static(payload))
        .await
        .unwrap();
    let other_blob_id = try_compute_git_blob_hash(b"other secret\n").unwrap();
    h.store
        .put_file(
            &project,
            &other_blob_id,
            Bytes::from_static(b"other secret\n"),
        )
        .await
        .unwrap();

    let entries = vec![TreeEntry {
        name: "hello.txt".into(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(jj_server_common::backend::File {
                id: blob_id.clone(),
                executable: false,
                copy_id: Vec::new(),
                size_bytes: None,
            })),
        }),
    }];
    let tree_id = compute_git_tree_hash(&entries).unwrap();
    h.store
        .put_tree(&project, &tree_id, &entries)
        .await
        .unwrap();

    let tree_hex = hex::encode(&tree_id);
    let blob_hex = hex::encode(&blob_id);

    // ReadTree returns metadata-only entry with size_bytes and accepts optional path.
    let rt = h
        .svc
        .read_tree(Request::new(ReadTreeRequest {
            project_id: project.clone(),
            tree_id: tree_hex.clone(),
            path: Some(String::new()),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(rt.tree_id, tree_hex);
    assert_eq!(rt.entries.len(), 1);
    assert_eq!(rt.entries[0].name, "hello.txt");
    assert_eq!(rt.entries[0].kind, TreeEntryKind::File as i32);
    assert_eq!(rt.entries[0].object_id, blob_hex);
    assert_eq!(rt.entries[0].size_bytes, payload.len() as u64);

    // ReadBlob streams exact byte range and sets eof only on the last chunk.
    let mut stream = h
        .svc
        .read_blob(Request::new(ReadBlobRequest {
            project_id: project.clone(),
            object_id: blob_hex.clone(),
            offset: 6,
            length: 6,
            path: Some("hello.txt".into()),
        }))
        .await
        .unwrap()
        .into_inner();
    let mut got = Vec::new();
    let mut saw_eof = false;
    while let Some(msg) = stream.next().await {
        let chunk = msg.unwrap();
        assert!(!saw_eof, "no ReadBlob frames may follow eof=true");
        assert_eq!(chunk.total_size, payload.len() as u64);
        got.extend_from_slice(&chunk.chunk);
        saw_eof = chunk.eof;
    }
    assert!(saw_eof);
    assert_eq!(got, b"ranged");

    // CommitTokenScope allows reachable blob and rejects unreachable blob.
    let authority =
        CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap();
    let root_hex = hex::encode(jj_server_common::ROOT_COMMIT_ID_BYTES);
    let (tok, _) = authority
        .mint(
            &project,
            &root_hex,
            Some(&tree_hex),
            None,
            Some(300),
            "jj-build",
        )
        .unwrap();
    let claims = authority.verify(&tok).unwrap();
    let scope = CommitTokenScope::from(&claims);

    let mut allowed_req = Request::new(ReadBlobRequest {
        project_id: project.clone(),
        object_id: blob_hex,
        offset: 0,
        length: 0,
        path: Some("hello.txt".into()),
    });
    allowed_req.extensions_mut().insert(scope.clone());
    assert!(h.svc.read_blob(allowed_req).await.is_ok());

    let mut denied_req = Request::new(ReadBlobRequest {
        project_id: project,
        object_id: hex::encode(&other_blob_id),
        offset: 0,
        length: 0,
        path: Some("other.txt".into()),
    });
    denied_req.extensions_mut().insert(scope);
    let err = h.svc.read_blob(denied_req).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_tree_and_read_blob_close_cross_project_oracle_and_edge_cases() {
    use bytes::Bytes;
    use jj_server_common::backend::{TreeEntry, TreeValue, tree_value};
    use jj_server_common::v1::{ReadBlobRequest, ReadTreeRequest, TreeEntryKind};
    use tokio_stream::StreamExt as _;

    use crate::auth::{CommitTokenAuthority, CommitTokenScope, is_read_only_grpc_path};
    use crate::hash_utils::{compute_git_tree_hash, try_compute_git_blob_hash};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-rt-edge");
    h.store.register_project(&project, None).await.unwrap();

    // Multi-chunk (> 64 KiB) executable file, symlink, and empty subtree.
    let big_payload = vec![b'z'; jj_server_common::FILE_STREAM_CHUNK_SIZE + 123];
    let big_id = try_compute_git_blob_hash(&big_payload).unwrap();
    h.store
        .put_file(&project, &big_id, Bytes::from(big_payload.clone()))
        .await
        .unwrap();
    let empty_id = try_compute_git_blob_hash(b"").unwrap();
    h.store
        .put_file(&project, &empty_id, Bytes::new())
        .await
        .unwrap();
    let sym_id = try_compute_git_blob_hash(b"run.sh").unwrap();
    h.store
        .put_symlink(&project, &sym_id, "run.sh")
        .await
        .unwrap();

    let entries = vec![
        TreeEntry {
            name: "link".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::SymlinkId(sym_id)),
            }),
        },
        TreeEntry {
            name: "run.sh".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(jj_server_common::backend::File {
                    id: big_id.clone(),
                    executable: true,
                    copy_id: Vec::new(),
                    size_bytes: None,
                })),
            }),
        },
        TreeEntry {
            name: "sub".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::TreeId(
                    jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
                )),
            }),
        },
    ];
    let tree_id = compute_git_tree_hash(&entries).unwrap();
    h.store
        .put_tree(&project, &tree_id, &entries)
        .await
        .unwrap();
    let tree_hex = hex::encode(&tree_id);

    // ReadTree returns executable, symlink, and subtree entries.
    let rt = h
        .svc
        .read_tree(Request::new(ReadTreeRequest {
            project_id: project.clone(),
            tree_id: tree_hex.clone(),
            path: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(rt.entries.len(), 3);
    assert_eq!(rt.entries[0].kind, TreeEntryKind::Symlink as i32);
    assert_eq!(rt.entries[0].symlink_target, "run.sh");
    assert_eq!(rt.entries[1].kind, TreeEntryKind::Executable as i32);
    assert!(rt.entries[1].executable);
    assert_eq!(rt.entries[1].size_bytes, big_payload.len() as u64);
    assert_eq!(rt.entries[2].kind, TreeEntryKind::Tree as i32);

    // Empty tree sentinel succeeds on registered project.
    let empty_rt = h
        .svc
        .read_tree(Request::new(ReadTreeRequest {
            project_id: project.clone(),
            tree_id: jj_server_common::EMPTY_TREE_ID_HEX.to_string(),
            path: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(empty_rt.entries.is_empty());

    // Cross-project CommitTokenScope against a non-existent project must return
    // PERMISSION_DENIED (not NOT_FOUND) before touching storage.
    let authority =
        CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap();
    let root_hex = hex::encode(jj_server_common::ROOT_COMMIT_ID_BYTES);
    let (tok, _) = authority
        .mint(
            &project,
            &root_hex,
            Some(&tree_hex),
            None,
            Some(300),
            "jj-build",
        )
        .unwrap();
    let scope = CommitTokenScope::from(&authority.verify(&tok).unwrap());

    let mut wrong_proj_tree = Request::new(ReadTreeRequest {
        project_id: "nonexistent-project-oracle".into(),
        tree_id: tree_hex.clone(),
        path: None,
    });
    wrong_proj_tree.extensions_mut().insert(scope.clone());
    assert_eq!(
        h.svc.read_tree(wrong_proj_tree).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    let mut wrong_proj_blob = Request::new(ReadBlobRequest {
        project_id: "nonexistent-project-oracle".into(),
        object_id: hex::encode(&big_id),
        offset: 0,
        length: 0,
        path: None,
    });
    wrong_proj_blob.extensions_mut().insert(scope.clone());
    assert_eq!(
        h.svc.read_blob(wrong_proj_blob).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    // ReadTree with CommitTokenScope rejects unreachable tree in the same project.
    let mut unreachable_tree = Request::new(ReadTreeRequest {
        project_id: project.clone(),
        tree_id: "ab".repeat(20),
        path: None,
    });
    unreachable_tree.extensions_mut().insert(scope);
    assert_eq!(
        h.svc.read_tree(unreachable_tree).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    // Multi-chunk ReadBlob streams across >64 KiB boundary with eof only on the final frame.
    let mut stream = h
        .svc
        .read_blob(Request::new(ReadBlobRequest {
            project_id: project.clone(),
            object_id: hex::encode(&big_id),
            offset: 0,
            length: 0,
            path: Some("run.sh".into()),
        }))
        .await
        .unwrap()
        .into_inner();
    let mut collected = Vec::new();
    let mut frames = 0;
    let mut saw_eof = false;
    while let Some(msg) = stream.next().await {
        let frame = msg.unwrap();
        assert!(!saw_eof, "no ReadBlob frames may follow eof=true");
        assert_eq!(frame.total_size, big_payload.len() as u64);
        frames += 1;
        collected.extend_from_slice(&frame.chunk);
        saw_eof = frame.eof;
    }
    assert!(frames >= 2);
    assert!(saw_eof);
    assert_eq!(collected, big_payload);

    // Explicit multi-chunk length reaching exact EOF, exceeding EOF, or saturating u64::MAX
    // streams the exact tail and marks eof only on the final chunk.
    for (offset, length) in [
        (10u64, big_payload.len() as u64 - 10),
        (10u64, big_payload.len() as u64 + 500),
        (10u64, u64::MAX),
    ] {
        let mut s = h
            .svc
            .read_blob(Request::new(ReadBlobRequest {
                project_id: project.clone(),
                object_id: hex::encode(&big_id),
                offset,
                length,
                path: Some("run.sh".into()),
            }))
            .await
            .unwrap()
            .into_inner();
        let mut tail = Vec::new();
        let mut tail_frames = 0;
        let mut tail_eof = false;
        while let Some(msg) = s.next().await {
            let frame = msg.unwrap();
            assert!(!tail_eof, "no ReadBlob frames may follow eof=true");
            assert_eq!(frame.total_size, big_payload.len() as u64);
            tail_frames += 1;
            tail.extend_from_slice(&frame.chunk);
            tail_eof = frame.eof;
        }
        assert!(tail_frames >= 2);
        assert!(tail_eof);
        assert_eq!(tail, &big_payload[offset as usize..]);
    }

    // offset >= total_size and 0-byte blob each return one empty eof frame.
    for (oid, offset, expected_total) in [
        (
            hex::encode(&big_id),
            big_payload.len() as u64,
            big_payload.len() as u64,
        ),
        (
            hex::encode(&big_id),
            big_payload.len() as u64 + 50,
            big_payload.len() as u64,
        ),
        (hex::encode(&empty_id), 0, 0),
    ] {
        let mut s = h
            .svc
            .read_blob(Request::new(ReadBlobRequest {
                project_id: project.clone(),
                object_id: oid,
                offset,
                length: 0,
                path: None,
            }))
            .await
            .unwrap()
            .into_inner();
        let frame = s.next().await.unwrap().unwrap();
        assert!(frame.chunk.is_empty());
        assert_eq!(frame.total_size, expected_total);
        assert!(frame.eof);
        assert!(s.next().await.is_none());
    }

    // Empty path on ReadBlob is rejected.
    let empty_path_err = h
        .svc
        .read_blob(Request::new(ReadBlobRequest {
            project_id: project,
            object_id: hex::encode(&big_id),
            offset: 0,
            length: 0,
            path: Some(String::new()),
        }))
        .await
        .unwrap_err();
    assert_eq!(empty_path_err.code(), Code::InvalidArgument);

    // worker-for-actor read-only path allowlist includes Query/Checkout/ReadTree/ReadBlob/GetStats,
    // not mutating RPCs like RunActions.
    assert!(is_read_only_grpc_path("/jj_server.v1.Workspaces/Query"));
    assert!(is_read_only_grpc_path("/jj_server.v1.Workspaces/Checkout"));
    assert!(is_read_only_grpc_path("/jj_server.v1.Workspaces/ReadTree"));
    assert!(is_read_only_grpc_path("/jj_server.v1.Workspaces/ReadBlob"));
    assert!(is_read_only_grpc_path("/jj_server.v1.Admin/GetStats"));
    assert!(!is_read_only_grpc_path(
        "/jj_server.v1.Workspaces/RunActions"
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_blob_propagates_trailing_corruption_error_after_expected_bytes() {
    use bytes::Bytes;
    use jj_server_common::v1::ReadBlobRequest;
    use tokio::sync::mpsc;
    use tokio_stream::StreamExt as _;

    use crate::hash_utils::try_compute_git_blob_hash;
    use crate::store::{
        BlobRecord, BlobStore, MemoryBlobStore, MemoryMetadataStore, StoreError, StoreResult,
    };

    struct TrailingErrorBlobStore {
        inner: MemoryBlobStore,
    }

    #[tonic::async_trait]
    impl BlobStore for TrailingErrorBlobStore {
        fn location_id(&self) -> &str {
            self.inner.location_id()
        }
        async fn put_blob(&self, blob_id: &[u8], data: Bytes) -> StoreResult<()> {
            self.inner.put_blob(blob_id, data).await
        }
        async fn get_blob(&self, blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
            self.inner.get_blob(blob_id).await
        }
        async fn get_blob_range_stream(
            self: Arc<Self>,
            record: BlobRecord,
            _offset: u64,
            _max_bytes: Option<u64>,
        ) -> StoreResult<Option<mpsc::Receiver<StoreResult<Bytes>>>> {
            let data = self.inner.get_blob(&record.blob_id).await?.unwrap();
            let (tx, rx) = mpsc::channel(4);
            tokio::spawn(async move {
                let _ = tx.send(Ok(data)).await;
                let _ = tx
                    .send(Err(StoreError::Corruption(
                        "trailing CRC32C mismatch".into(),
                    )))
                    .await;
            });
            Ok(Some(rx))
        }
    }

    let store = Arc::new(CompositeStore::new(
        Arc::new(MemoryMetadataStore::new()),
        Arc::new(TrailingErrorBlobStore {
            inner: MemoryBlobStore::new(),
        }),
    ));
    let h = harness(store);
    let project = unique("proj-trailing-err");
    h.store.register_project(&project, None).await.unwrap();
    let payload = b"corrupt-at-eof";
    let blob_id = try_compute_git_blob_hash(payload).unwrap();
    h.store
        .put_file(&project, &blob_id, Bytes::from_static(payload))
        .await
        .unwrap();

    let mut stream = h
        .svc
        .read_blob(Request::new(ReadBlobRequest {
            project_id: project,
            object_id: hex::encode(&blob_id),
            offset: 0,
            length: 0,
            path: None,
        }))
        .await
        .unwrap()
        .into_inner();
    let mut saw_err = None;
    while let Some(item) = stream.next().await {
        match item {
            Ok(frame) => {
                assert!(
                    !frame.eof,
                    "ReadBlob must not emit eof=true before trailing stream error"
                );
            }
            Err(status) => {
                saw_err = Some(status);
                break;
            }
        }
    }
    let err =
        saw_err.expect("ReadBlob must propagate trailing Corruption error instead of eof=true");
    assert_eq!(err.code(), Code::DataLoss);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_tree_and_read_blob_validate_hex_digests_without_echoing_input() {
    use jj_server_common::v1::{ReadBlobRequest, ReadTreeRequest};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-hex");
    h.store.register_project(&project, None).await.unwrap();

    let huge = "a".repeat(10_000);
    let non_hex_exact = "g".repeat(jj_server_common::TREE_ID_LENGTH * 2);
    for bad in ["", "   ", "deadbeef", huge.as_str(), non_hex_exact.as_str()] {
        let tree_err = h
            .svc
            .read_tree(Request::new(ReadTreeRequest {
                project_id: project.clone(),
                tree_id: bad.to_string(),
                path: None,
            }))
            .await
            .unwrap_err();
        assert_eq!(tree_err.code(), Code::InvalidArgument, "tree_id={bad:?}");
        assert!(
            tree_err.message().len() < 128,
            "error message too long: {}",
            tree_err.message()
        );
        assert!(
            !tree_err.message().contains("deadbeef")
                && !tree_err.message().contains("aaaaaaaa")
                && !tree_err.message().contains("gggg"),
            "error message echoed raw input: {}",
            tree_err.message()
        );

        let blob_err = h
            .svc
            .read_blob(Request::new(ReadBlobRequest {
                project_id: project.clone(),
                object_id: bad.to_string(),
                offset: 0,
                length: 0,
                path: None,
            }))
            .await
            .unwrap_err();
        assert_eq!(blob_err.code(), Code::InvalidArgument, "object_id={bad:?}");
        assert!(
            blob_err.message().len() < 128,
            "error message too long: {}",
            blob_err.message()
        );
        assert!(
            !blob_err.message().contains("deadbeef")
                && !blob_err.message().contains("aaaaaaaa")
                && !blob_err.message().contains("gggg"),
            "error message echoed raw input: {}",
            blob_err.message()
        );
    }

    // Valid uppercase hex with surrounding whitespace is accepted and canonicalized to lowercase.
    let upper_empty = format!(
        "  {}  ",
        jj_server_common::EMPTY_TREE_ID_HEX.to_ascii_uppercase()
    );
    let resp = h
        .svc
        .read_tree(Request::new(ReadTreeRequest {
            project_id: project,
            tree_id: upper_empty,
            path: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.tree_id, jj_server_common::EMPTY_TREE_ID_HEX);
    assert!(resp.entries.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_blob_maps_oversized_and_truncated_streams_to_data_loss() {
    use bytes::Bytes;
    use jj_server_common::v1::ReadBlobRequest;
    use tokio::sync::mpsc;
    use tokio_stream::StreamExt as _;

    use crate::hash_utils::try_compute_git_blob_hash;
    use crate::store::{
        BlobRecord, BlobStore, CompositeStoreConfig, MemoryBlobStore, MemoryMetadataStore,
        StoreResult,
    };

    #[derive(Clone, Copy)]
    enum FaultMode {
        SingleChunkOversized,
        TrailingExtraChunk,
        TruncatedEarly,
    }

    struct FaultyStreamBlobStore {
        inner: MemoryBlobStore,
        mode: FaultMode,
    }

    #[tonic::async_trait]
    impl BlobStore for FaultyStreamBlobStore {
        fn location_id(&self) -> &str {
            self.inner.location_id()
        }
        async fn put_blob(&self, blob_id: &[u8], data: Bytes) -> StoreResult<()> {
            self.inner.put_blob(blob_id, data).await
        }
        async fn get_blob(&self, blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
            self.inner.get_blob(blob_id).await
        }
        async fn get_blob_range_stream(
            self: Arc<Self>,
            record: BlobRecord,
            _offset: u64,
            _max_bytes: Option<u64>,
        ) -> StoreResult<Option<mpsc::Receiver<StoreResult<Bytes>>>> {
            let data = self.inner.get_blob(&record.blob_id).await?.unwrap();
            let mode = self.mode;
            let (tx, rx) = mpsc::channel(4);
            tokio::spawn(async move {
                match mode {
                    FaultMode::SingleChunkOversized => {
                        let mut extra = data.to_vec();
                        extra.extend_from_slice(b"-overflow");
                        let _ = tx.send(Ok(Bytes::from(extra))).await;
                    }
                    FaultMode::TrailingExtraChunk => {
                        let _ = tx.send(Ok(data)).await;
                        let _ = tx.send(Ok(Bytes::from_static(b"!"))).await;
                    }
                    FaultMode::TruncatedEarly => {
                        let _ = tx.send(Ok(data.slice(..data.len() / 2))).await;
                    }
                }
            });
            Ok(Some(rx))
        }
    }

    let payload = b"expected-payload";
    let blob_id = try_compute_git_blob_hash(payload).unwrap();
    let blob_hex = hex::encode(&blob_id);

    for mode in [
        FaultMode::SingleChunkOversized,
        FaultMode::TrailingExtraChunk,
        FaultMode::TruncatedEarly,
    ] {
        let store = Arc::new(CompositeStore::with_config(
            Arc::new(MemoryMetadataStore::new()),
            Arc::new(FaultyStreamBlobStore {
                inner: MemoryBlobStore::new(),
                mode,
            }),
            CompositeStoreConfig {
                inline_blob_threshold: 0,
                ..Default::default()
            },
        ));
        let h = harness(store);
        let project = unique("proj-bad-stream");
        h.store.register_project(&project, None).await.unwrap();
        h.store
            .put_file(&project, &blob_id, Bytes::from_static(payload))
            .await
            .unwrap();

        let mut stream = h
            .svc
            .read_blob(Request::new(ReadBlobRequest {
                project_id: project,
                object_id: blob_hex.clone(),
                offset: 0,
                length: 0,
                path: None,
            }))
            .await
            .unwrap()
            .into_inner();
        let mut saw_err = None;
        while let Some(item) = stream.next().await {
            match item {
                Ok(frame) => {
                    assert!(
                        !frame.eof,
                        "ReadBlob must not emit eof=true on corrupt stream"
                    );
                }
                Err(status) => {
                    saw_err = Some(status);
                    break;
                }
            }
        }
        let err = saw_err.expect("corrupt stream must terminate with an error");
        assert_eq!(err.code(), Code::DataLoss);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_blob_commit_scope_enforces_nested_reachability_and_caps_blobs() {
    use bytes::Bytes;
    use jj_server_common::backend::{File, TreeEntry, TreeValue, tree_value};
    use jj_server_common::v1::ReadBlobRequest;
    use tokio_stream::StreamExt as _;

    use super::collect_reachable_objects_capped;
    use crate::auth::{CommitTokenAuthority, CommitTokenScope};
    use crate::hash_utils::{
        compute_git_tree_hash, try_compute_git_blob_hash, verify_or_compute_git_commit_hash,
    };

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-scope-blobs");
    h.store.register_project(&project, None).await.unwrap();

    let b1 = try_compute_git_blob_hash(b"blob-1").unwrap();
    let b2 = try_compute_git_blob_hash(b"blob-2").unwrap();
    let b3 = try_compute_git_blob_hash(b"blob-3").unwrap();
    let secret = try_compute_git_blob_hash(b"out-of-scope").unwrap();
    for (id, data) in [
        (&b1, b"blob-1".as_slice()),
        (&b2, b"blob-2".as_slice()),
        (&b3, b"blob-3".as_slice()),
        (&secret, b"out-of-scope".as_slice()),
    ] {
        h.store
            .put_file(&project, id, Bytes::copy_from_slice(data))
            .await
            .unwrap();
    }

    let file_entry = |name: &str, id: &Vec<u8>| TreeEntry {
        name: name.into(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: id.clone(),
                executable: false,
                copy_id: Vec::new(),
                size_bytes: None,
            })),
        }),
    };

    // Subtree contains a duplicate reference to b1 plus distinct b2.
    let sub_entries = vec![
        file_entry("dup_a.txt", &b1),
        file_entry("dup_b.txt", &b1),
        file_entry("two.txt", &b2),
    ];
    let sub_tree_id = compute_git_tree_hash(&sub_entries).unwrap();
    h.store
        .put_tree(&project, &sub_tree_id, &sub_entries)
        .await
        .unwrap();

    let root_entries = vec![
        file_entry("three.txt", &b3),
        TreeEntry {
            name: "sub".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::TreeId(sub_tree_id)),
            }),
        },
    ];
    let root_tree_id = compute_git_tree_hash(&root_entries).unwrap();
    h.store
        .put_tree(&project, &root_tree_id, &root_entries)
        .await
        .unwrap();

    // Unique blob count is 3 (b1 is duplicated across two entries): cap=3 succeeds, cap=2 fails.
    let ok =
        collect_reachable_objects_capped(&h.store, &project, vec![root_tree_id.clone()], 16, 3)
            .await
            .expect("3 unique blobs fits max_blobs=3");
    assert_eq!(ok.blobs.len(), 3);
    assert!(ok.blobs.contains(&b1));
    assert!(ok.blobs.contains(&b2));
    assert!(ok.blobs.contains(&b3));
    assert!(!ok.blobs.contains(&secret));

    let cap_err =
        collect_reachable_objects_capped(&h.store, &project, vec![root_tree_id.clone()], 16, 2)
            .await
            .err()
            .expect("3 unique blobs must exceed max_blobs=2");
    assert_eq!(cap_err.code(), Code::ResourceExhausted);

    // Mint a commit-scoped token bound to a commit pointing at root_tree_id (no base_tree_id).
    let sig = jj_server_common::backend::Signature {
        name: "Test".into(),
        email: "test@example.com".into(),
        timestamp: Some(jj_server_common::backend::Timestamp {
            millis_since_epoch: 1_700_000_000_000,
            tz_offset: 0,
        }),
    };
    let mut commit = jj_server_common::backend::Commit {
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![root_tree_id],
        change_id: vec![0x55; jj_server_common::CHANGE_ID_LENGTH],
        description: "nested commit".into(),
        author: Some(sig.clone()),
        committer: Some(sig),
        ..Default::default()
    };
    let commit_id = verify_or_compute_git_commit_hash(&mut commit).unwrap();
    h.store
        .put_commit(&project, &commit_id, &commit)
        .await
        .unwrap();

    let authority =
        CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap();
    let (tok, _) = authority
        .mint(
            &project,
            &hex::encode(&commit_id),
            None,
            None,
            Some(300),
            "bot",
        )
        .unwrap();
    let scope = CommitTokenScope::from(&authority.verify(&tok).unwrap());

    let mut nested_req = Request::new(ReadBlobRequest {
        project_id: project.clone(),
        object_id: hex::encode(&b2),
        offset: 0,
        length: 0,
        path: Some("sub/two.txt".into()),
    });
    nested_req.extensions_mut().insert(scope.clone());
    let mut stream = h.svc.read_blob(nested_req).await.unwrap().into_inner();
    let frame = stream.next().await.unwrap().unwrap();
    assert_eq!(frame.chunk, b"blob-2");
    assert!(frame.eof);
    assert!(stream.next().await.is_none());

    let mut secret_req = Request::new(ReadBlobRequest {
        project_id: project,
        object_id: hex::encode(&secret),
        offset: 0,
        length: 0,
        path: None,
    });
    secret_req.extensions_mut().insert(scope);
    assert_eq!(
        h.svc.read_blob(secret_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_tree_validates_entries_upfront_and_deduplicates_symlink_fetches() {
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use jj_server_common::backend::{Commit, File, TreeEntry, TreeValue, tree_value};
    use jj_server_common::op_store::{Operation, View};
    use jj_server_common::v1::{ReadTreeRequest, TreeEntryKind};
    use jj_server_common::workspace::WorkspaceState;

    use crate::hash_utils::try_compute_git_blob_hash;
    use crate::store::{BlobRecord, CommitId, MemoryMetadataStore, OpId, StoreResult};

    struct CountingReadTreeMeta {
        inner: MemoryMetadataStore,
        symlink_fetches: AtomicUsize,
        blob_size_batches: AtomicUsize,
    }

    #[tonic::async_trait]
    impl MetadataStore for CountingReadTreeMeta {
        fn backend_name(&self) -> &'static str {
            "counting-read-tree-memory"
        }
        async fn register_project(&self, project_id: &str, name: Option<&str>) -> StoreResult<()> {
            self.inner.register_project(project_id, name).await
        }
        async fn is_project_registered(&self, project_id: &str) -> StoreResult<bool> {
            self.inner.is_project_registered(project_id).await
        }
        async fn get_repo_project_id(&self, repo_id: &str) -> StoreResult<Option<String>> {
            self.inner.get_repo_project_id(repo_id).await
        }
        async fn get_repo_project_and_op_heads(
            &self,
            repo_id: &str,
        ) -> StoreResult<(String, Vec<OpId>)> {
            self.inner.get_repo_project_and_op_heads(repo_id).await
        }
        async fn register_repo_in_project(
            &self,
            repo_id: &str,
            project_id: &str,
            name: Option<&str>,
        ) -> StoreResult<String> {
            self.inner
                .register_repo_in_project(repo_id, project_id, name)
                .await
        }
        async fn delete_repository(
            &self,
            repo_id: &str,
            expected_project_id: Option<&str>,
        ) -> StoreResult<bool> {
            self.inner
                .delete_repository(repo_id, expected_project_id)
                .await
        }
        async fn get_commit(
            &self,
            project_id: &str,
            commit_id: &[u8],
        ) -> StoreResult<Option<Commit>> {
            self.inner.get_commit(project_id, commit_id).await
        }
        async fn get_commit_generation(
            &self,
            project_id: &str,
            commit_id: &[u8],
        ) -> StoreResult<Option<u64>> {
            self.inner
                .get_commit_generation(project_id, commit_id)
                .await
        }
        async fn put_commit(
            &self,
            project_id: &str,
            commit_id: &[u8],
            commit: &Commit,
            generation: u64,
        ) -> StoreResult<()> {
            self.inner
                .put_commit(project_id, commit_id, commit, generation)
                .await
        }
        async fn list_commit_ids(
            &self,
            project_id: &str,
            after_commit_id: Option<&[u8]>,
            limit: usize,
        ) -> StoreResult<Vec<CommitId>> {
            self.inner
                .list_commit_ids(project_id, after_commit_id, limit)
                .await
        }
        async fn current_commit_watermark(&self, project_id: &str) -> StoreResult<Vec<u8>> {
            self.inner.current_commit_watermark(project_id).await
        }
        async fn list_commit_ids_since(
            &self,
            project_id: &str,
            since_token: &[u8],
            limit: usize,
        ) -> StoreResult<(Vec<CommitId>, Vec<u8>, bool)> {
            self.inner
                .list_commit_ids_since(project_id, since_token, limit)
                .await
        }
        async fn resolve_commit_id_prefix(
            &self,
            project_id: &str,
            min_id: &[u8],
            max_id: &[u8],
        ) -> StoreResult<Vec<CommitId>> {
            self.inner
                .resolve_commit_id_prefix(project_id, min_id, max_id)
                .await
        }
        async fn get_tree(
            &self,
            project_id: &str,
            tree_id: &[u8],
        ) -> StoreResult<Option<Vec<TreeEntry>>> {
            self.inner.get_tree(project_id, tree_id).await
        }
        async fn put_tree(
            &self,
            project_id: &str,
            tree_id: &[u8],
            entries: &[TreeEntry],
        ) -> StoreResult<()> {
            self.inner.put_tree(project_id, tree_id, entries).await
        }
        async fn find_existing_trees(
            &self,
            project_id: &str,
            tree_ids: &[Vec<u8>],
        ) -> StoreResult<HashSet<Vec<u8>>> {
            self.inner.find_existing_trees(project_id, tree_ids).await
        }
        async fn get_symlink(
            &self,
            project_id: &str,
            symlink_id: &[u8],
        ) -> StoreResult<Option<String>> {
            self.symlink_fetches.fetch_add(1, Ordering::SeqCst);
            self.inner.get_symlink(project_id, symlink_id).await
        }
        async fn put_symlink(
            &self,
            project_id: &str,
            symlink_id: &[u8],
            target: &str,
        ) -> StoreResult<()> {
            self.inner.put_symlink(project_id, symlink_id, target).await
        }
        async fn find_existing_symlinks(
            &self,
            project_id: &str,
            symlink_ids: &[Vec<u8>],
        ) -> StoreResult<HashSet<Vec<u8>>> {
            self.inner
                .find_existing_symlinks(project_id, symlink_ids)
                .await
        }
        async fn get_blob_record(
            &self,
            project_id: &str,
            blob_id: &[u8],
        ) -> StoreResult<Option<BlobRecord>> {
            self.inner.get_blob_record(project_id, blob_id).await
        }
        async fn get_blob_sizes_batch(
            &self,
            project_id: &str,
            blob_ids: &[Vec<u8>],
        ) -> StoreResult<HashMap<Vec<u8>, u64>> {
            self.blob_size_batches.fetch_add(1, Ordering::SeqCst);
            self.inner.get_blob_sizes_batch(project_id, blob_ids).await
        }
        async fn get_global_blob_record(&self, blob_id: &[u8]) -> StoreResult<Option<BlobRecord>> {
            self.inner.get_global_blob_record(blob_id).await
        }
        async fn put_blob_record(&self, project_id: &str, record: &BlobRecord) -> StoreResult<()> {
            self.inner.put_blob_record(project_id, record).await
        }
        async fn add_blob_replica_location(
            &self,
            blob_id: &[u8],
            location: &str,
        ) -> StoreResult<()> {
            self.inner
                .add_blob_replica_location(blob_id, location)
                .await
        }
        async fn get_operation(
            &self,
            repo_id: &str,
            op_id: &[u8],
        ) -> StoreResult<Option<Operation>> {
            self.inner.get_operation(repo_id, op_id).await
        }
        async fn get_operation_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            op_id: &[u8],
        ) -> StoreResult<Option<Operation>> {
            self.inner
                .get_operation_for_project(repo_id, expected_project_id, op_id)
                .await
        }
        async fn put_operation(
            &self,
            repo_id: &str,
            op_id: &[u8],
            op: &Operation,
        ) -> StoreResult<()> {
            self.inner.put_operation(repo_id, op_id, op).await
        }
        async fn put_operation_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            op_id: &[u8],
            op: &Operation,
            require_dependencies_exist: bool,
        ) -> StoreResult<()> {
            self.inner
                .put_operation_for_project(
                    repo_id,
                    expected_project_id,
                    op_id,
                    op,
                    require_dependencies_exist,
                )
                .await
        }
        async fn resolve_operation_id_prefix(
            &self,
            repo_id: &str,
            min_id: &[u8],
            max_id: &[u8],
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .resolve_operation_id_prefix(repo_id, min_id, max_id)
                .await
        }
        async fn resolve_operation_id_prefix_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            min_id: &[u8],
            max_id: &[u8],
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .resolve_operation_id_prefix_for_project(
                    repo_id,
                    expected_project_id,
                    min_id,
                    max_id,
                )
                .await
        }
        async fn get_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<Option<View>> {
            self.inner.get_view(repo_id, view_id).await
        }
        async fn get_view_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
        ) -> StoreResult<Option<View>> {
            self.inner
                .get_view_for_project(repo_id, expected_project_id, view_id)
                .await
        }
        async fn has_view_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
        ) -> StoreResult<bool> {
            self.inner
                .has_view_for_project(repo_id, expected_project_id, view_id)
                .await
        }
        async fn put_view(&self, repo_id: &str, view_id: &[u8], view: &View) -> StoreResult<()> {
            self.inner.put_view(repo_id, view_id, view).await
        }
        async fn put_view_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
            view: &View,
        ) -> StoreResult<()> {
            self.inner
                .put_view_for_project(repo_id, expected_project_id, view_id, view)
                .await
        }
        async fn get_op_heads(&self, repo_id: &str) -> StoreResult<Option<Vec<OpId>>> {
            self.inner.get_op_heads(repo_id).await
        }
        async fn update_op_heads(
            &self,
            repo_id: &str,
            old_ids: &[Vec<u8>],
            new_id: &[u8],
        ) -> StoreResult<Vec<OpId>> {
            self.inner.update_op_heads(repo_id, old_ids, new_id).await
        }
        async fn update_op_heads_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            old_head_ids: &[Vec<u8>],
            new_head_id: &[u8],
            require_op_exists: bool,
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .update_op_heads_for_project(
                    repo_id,
                    expected_project_id,
                    old_head_ids,
                    new_head_id,
                    require_op_exists,
                )
                .await
        }
        async fn publish_operation_atomic(
            &self,
            repo_id: &str,
            view_id: &[u8],
            view: &View,
            op_id: &[u8],
            op: &Operation,
            old_ids: &[Vec<u8>],
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .publish_operation_atomic(repo_id, view_id, view, op_id, op, old_ids)
                .await
        }
        async fn publish_operation_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
            view: &View,
            op_id: &[u8],
            op: &Operation,
            old_op_head_ids: &[Vec<u8>],
            require_dependencies_exist: bool,
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .publish_operation_for_project(
                    repo_id,
                    expected_project_id,
                    view_id,
                    view,
                    op_id,
                    op,
                    old_op_head_ids,
                    require_dependencies_exist,
                )
                .await
        }
        async fn compare_and_swap_op_heads(
            &self,
            repo_id: &str,
            expected_old_ids: &[Vec<u8>],
            new_id: &[u8],
        ) -> StoreResult<()> {
            self.inner
                .compare_and_swap_op_heads(repo_id, expected_old_ids, new_id)
                .await
        }
        async fn update_op_heads_cas_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            expected_exact_heads: &[Vec<u8>],
            new_head_id: &[u8],
            require_op_exists: bool,
        ) -> StoreResult<()> {
            self.inner
                .update_op_heads_cas_for_project(
                    repo_id,
                    expected_project_id,
                    expected_exact_heads,
                    new_head_id,
                    require_op_exists,
                )
                .await
        }
        async fn get_workspace(
            &self,
            repo_id: &str,
            workspace_name: &str,
        ) -> StoreResult<Option<WorkspaceState>> {
            self.inner.get_workspace(repo_id, workspace_name).await
        }
        async fn get_repo_project_and_workspace(
            &self,
            repo_id: &str,
            workspace_name: &str,
        ) -> StoreResult<Option<(String, Option<WorkspaceState>)>> {
            self.inner
                .get_repo_project_and_workspace(repo_id, workspace_name)
                .await
        }
        async fn put_workspace_cas(
            &self,
            workspace: &WorkspaceState,
            expected_operation_id: Option<&[u8]>,
        ) -> StoreResult<()> {
            self.inner
                .put_workspace_cas(workspace, expected_operation_id)
                .await
        }
        async fn put_workspace_cas_for_project(
            &self,
            expected_project_id: &str,
            workspace: &WorkspaceState,
            expected_operation_id: Option<&[u8]>,
            require_operation_exists: bool,
        ) -> StoreResult<()> {
            self.inner
                .put_workspace_cas_for_project(
                    expected_project_id,
                    workspace,
                    expected_operation_id,
                    require_operation_exists,
                )
                .await
        }
        async fn list_workspaces(&self, repo_id: &str) -> StoreResult<Vec<WorkspaceState>> {
            self.inner.list_workspaces(repo_id).await
        }
        async fn list_workspaces_page_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            after_workspace_name: Option<&str>,
            limit: usize,
            max_bytes: Option<usize>,
        ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
            self.inner
                .list_workspaces_page_for_project(
                    repo_id,
                    expected_project_id,
                    after_workspace_name,
                    limit,
                    max_bytes,
                )
                .await
        }
        async fn delete_workspace(&self, repo_id: &str, workspace_name: &str) -> StoreResult<bool> {
            self.inner.delete_workspace(repo_id, workspace_name).await
        }
        async fn delete_workspace_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            workspace_name: &str,
        ) -> StoreResult<bool> {
            self.inner
                .delete_workspace_for_project(repo_id, expected_project_id, workspace_name)
                .await
        }
    }

    let meta = Arc::new(CountingReadTreeMeta {
        inner: MemoryMetadataStore::new(),
        symlink_fetches: AtomicUsize::new(0),
        blob_size_batches: AtomicUsize::new(0),
    });
    let store = Arc::new(CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    let h = harness(store);
    let project = unique("proj-rt-dedup");
    meta.register_project(&project, None).await.unwrap();

    let sym_shared = try_compute_git_blob_hash(b"shared/target").unwrap();
    let sym_unique = try_compute_git_blob_hash(b"other/target").unwrap();
    meta.put_symlink(&project, &sym_shared, "shared/target")
        .await
        .unwrap();
    meta.put_symlink(&project, &sym_unique, "other/target")
        .await
        .unwrap();

    let dedup_tree_id = vec![0x31; jj_server_common::TREE_ID_LENGTH];
    meta.put_tree(
        &project,
        &dedup_tree_id,
        &[
            TreeEntry {
                name: "l1".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::SymlinkId(sym_shared.clone())),
                }),
            },
            TreeEntry {
                name: "l2".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::SymlinkId(sym_shared.clone())),
                }),
            },
            TreeEntry {
                name: "l3".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::SymlinkId(sym_shared.clone())),
                }),
            },
            TreeEntry {
                name: "l4".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::SymlinkId(sym_unique.clone())),
                }),
            },
        ],
    )
    .await
    .unwrap();

    let resp = h
        .svc
        .read_tree(Request::new(ReadTreeRequest {
            project_id: project.clone(),
            tree_id: hex::encode(&dedup_tree_id),
            path: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.entries.len(), 4);
    for (idx, expected_target) in [
        (0, "shared/target"),
        (1, "shared/target"),
        (2, "shared/target"),
        (3, "other/target"),
    ] {
        assert_eq!(resp.entries[idx].kind, TreeEntryKind::Symlink as i32);
        assert_eq!(resp.entries[idx].symlink_target, expected_target);
        assert_eq!(resp.entries[idx].size_bytes, expected_target.len() as u64);
    }
    assert_eq!(
        meta.symlink_fetches.load(Ordering::SeqCst),
        2,
        "shared SymlinkId must be fetched only once"
    );

    // Unsupported or missing TreeValue variants must fail upfront before any blob-size batch or
    // symlink fetch runs.
    let file_without_size = TreeEntry {
        name: "a_file".into(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: vec![0xaa; jj_server_common::FILE_ID_LENGTH],
                executable: false,
                copy_id: Vec::new(),
                size_bytes: None,
            })),
        }),
    };
    let symlink_entry = TreeEntry {
        name: "b_link".into(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::SymlinkId(sym_shared)),
        }),
    };
    for (tag, bad_entry, expected_code) in [
        (
            0x41u8,
            TreeEntry {
                name: "z_conflict".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::ConflictId(vec![0x12; 20])),
                }),
            },
            Code::FailedPrecondition,
        ),
        (
            0x42u8,
            TreeEntry {
                name: "z_submodule".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::GitSubmoduleId(vec![0x34; 20])),
                }),
            },
            Code::FailedPrecondition,
        ),
        (
            0x43u8,
            TreeEntry {
                name: "z_missing".into(),
                value: None,
            },
            Code::Internal,
        ),
    ] {
        meta.symlink_fetches.store(0, Ordering::SeqCst);
        meta.blob_size_batches.store(0, Ordering::SeqCst);
        let bad_tree_id = vec![tag; jj_server_common::TREE_ID_LENGTH];
        meta.put_tree(
            &project,
            &bad_tree_id,
            &[file_without_size.clone(), symlink_entry.clone(), bad_entry],
        )
        .await
        .unwrap();

        let err = h
            .svc
            .read_tree(Request::new(ReadTreeRequest {
                project_id: project.clone(),
                tree_id: hex::encode(&bad_tree_id),
                path: None,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), expected_code);
        assert_eq!(
            meta.blob_size_batches.load(Ordering::SeqCst),
            0,
            "unsupported entry must fail before get_blob_sizes_batch"
        );
        assert_eq!(
            meta.symlink_fetches.load(Ordering::SeqCst),
            0,
            "unsupported entry must fail before get_symlink"
        );
    }
}

#[test]
fn commit_scope_cache_enforces_byte_budget_and_skips_oversized_entries() {
    use super::{CommitReachableObjects, CommitScopeCache, DigestSetBuilder};
    use crate::auth::CommitTokenScope;

    fn make_scope(tag: &str) -> CommitTokenScope {
        CommitTokenScope {
            project_id: "proj-budget".into(),
            commit_id: format!("{tag:0>40}"),
            base_tree_id: None,
            base_commit_id: None,
        }
    }

    fn make_reachable(
        seed: u8,
        num_blobs: usize,
        extra_other: Option<Vec<u8>>,
    ) -> Arc<CommitReachableObjects> {
        let mut trees = DigestSetBuilder::default();
        trees.insert(jj_server_common::EMPTY_TREE_ID_BYTES.to_vec());
        let mut blobs = DigestSetBuilder::default();
        for i in 0..num_blobs {
            let mut id = [0u8; jj_server_common::FILE_ID_LENGTH];
            id[0] = seed;
            id[1..9].copy_from_slice(&(i as u64).to_be_bytes());
            blobs.insert(id.to_vec());
        }
        if let Some(other) = extra_other {
            blobs.insert(other);
        }
        Arc::new(CommitReachableObjects {
            trees: trees.finish(),
            blobs: blobs.finish(),
        })
    }

    let entry_a = make_reachable(1, 5, Some(vec![0xfe; 32]));
    let entry_b = make_reachable(2, 5, None);
    let entry_c = make_reachable(3, 5, None);
    let entry_oversized = make_reachable(4, 25, None);

    // CompactDigestSet handles both 20-byte digests and non-20-byte fallback IDs.
    assert!(
        entry_a
            .trees
            .contains(&jj_server_common::EMPTY_TREE_ID_BYTES)
    );
    assert!(entry_a.blobs.contains(&[0xfe; 32]));
    assert!(!entry_a.blobs.contains(&[0xfd; 32]));
    let mut probe_b = [0u8; jj_server_common::FILE_ID_LENGTH];
    probe_b[0] = 2;
    assert!(entry_b.blobs.contains(&probe_b));

    let single_size = entry_b.estimated_bytes();
    assert!(entry_a.estimated_bytes() > single_size);
    let budget = entry_a.estimated_bytes() + single_size;
    assert!(entry_oversized.estimated_bytes() > budget);

    let mut cache = CommitScopeCache::new(16, budget);
    let scope_a = make_scope("a");
    let scope_b = make_scope("b");
    let scope_c = make_scope("c");
    let scope_big = make_scope("big");

    assert!(cache.put(scope_a.clone(), Arc::clone(&entry_a)));
    assert!(cache.put(scope_b.clone(), Arc::clone(&entry_b)));
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.total_bytes(), budget);

    // Touch scope_a so scope_b becomes the least-recently-used entry.
    assert!(cache.get(&scope_a).is_some());

    // Inserting scope_c exceeds the byte budget and must evict scope_b (LRU), keeping a and c.
    assert!(cache.put(scope_c.clone(), Arc::clone(&entry_c)));
    assert_eq!(cache.len(), 2);
    assert!(cache.total_bytes() <= budget);
    assert!(cache.get(&scope_b).is_none());
    assert!(cache.get(&scope_a).is_some());
    assert!(cache.get(&scope_c).is_some());

    // An entry larger than the whole budget is skipped without evicting existing entries.
    let bytes_before = cache.total_bytes();
    assert!(!cache.put(scope_big.clone(), Arc::clone(&entry_oversized)));
    assert!(cache.get(&scope_big).is_none());
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.total_bytes(), bytes_before);
    assert!(cache.get(&scope_a).is_some());
    assert!(cache.get(&scope_c).is_some());

    // Re-inserting an existing key replaces its byte weight cleanly without leaking.
    let smaller_a = make_reachable(1, 1, None);
    assert!(cache.put(scope_a.clone(), Arc::clone(&smaller_a)));
    assert_eq!(cache.len(), 2);
    assert_eq!(
        cache.total_bytes(),
        smaller_a.estimated_bytes() + entry_c.estimated_bytes()
    );
}

struct GatedWalkMeta {
    inner: crate::store::MemoryMetadataStore,
    tree_fetches: std::sync::atomic::AtomicUsize,
    symlink_fetches: std::sync::atomic::AtomicUsize,
    pause_next_fetch: std::sync::atomic::AtomicBool,
    fail_next_fetch: std::sync::atomic::AtomicBool,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    active_block: std::sync::Mutex<Option<Arc<tokio::sync::Notify>>>,
}

impl GatedWalkMeta {
    fn new() -> Self {
        Self {
            inner: crate::store::MemoryMetadataStore::new(),
            tree_fetches: std::sync::atomic::AtomicUsize::new(0),
            symlink_fetches: std::sync::atomic::AtomicUsize::new(0),
            pause_next_fetch: std::sync::atomic::AtomicBool::new(false),
            fail_next_fetch: std::sync::atomic::AtomicBool::new(false),
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            active_block: std::sync::Mutex::new(None),
        }
    }

    fn arm_pause(&self) {
        *self.active_block.lock().unwrap() = Some(Arc::clone(&self.release));
        self.pause_next_fetch
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

#[tonic::async_trait]
impl MetadataStore for GatedWalkMeta {
    fn backend_name(&self) -> &'static str {
        "gated-walk-memory"
    }
    async fn register_project(
        &self,
        project_id: &str,
        name: Option<&str>,
    ) -> crate::store::StoreResult<()> {
        self.inner.register_project(project_id, name).await
    }
    async fn is_project_registered(&self, project_id: &str) -> crate::store::StoreResult<bool> {
        self.inner.is_project_registered(project_id).await
    }
    async fn get_repo_project_id(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<Option<String>> {
        self.inner.get_repo_project_id(repo_id).await
    }
    async fn get_repo_project_and_op_heads(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<(String, Vec<crate::store::OpId>)> {
        self.inner.get_repo_project_and_op_heads(repo_id).await
    }
    async fn register_repo_in_project(
        &self,
        repo_id: &str,
        project_id: &str,
        name: Option<&str>,
    ) -> crate::store::StoreResult<String> {
        self.inner
            .register_repo_in_project(repo_id, project_id, name)
            .await
    }
    async fn delete_repository(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
    ) -> crate::store::StoreResult<bool> {
        self.inner
            .delete_repository(repo_id, expected_project_id)
            .await
    }
    async fn get_commit(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::backend::Commit>> {
        self.inner.get_commit(project_id, commit_id).await
    }
    async fn get_commit_generation(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> crate::store::StoreResult<Option<u64>> {
        self.inner
            .get_commit_generation(project_id, commit_id)
            .await
    }
    async fn put_commit(
        &self,
        project_id: &str,
        commit_id: &[u8],
        commit: &jj_server_common::backend::Commit,
        generation: u64,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_commit(project_id, commit_id, commit, generation)
            .await
    }
    async fn list_commit_ids(
        &self,
        project_id: &str,
        after_commit_id: Option<&[u8]>,
        limit: usize,
    ) -> crate::store::StoreResult<Vec<crate::store::CommitId>> {
        self.inner
            .list_commit_ids(project_id, after_commit_id, limit)
            .await
    }
    async fn current_commit_watermark(
        &self,
        project_id: &str,
    ) -> crate::store::StoreResult<Vec<u8>> {
        self.inner.current_commit_watermark(project_id).await
    }
    async fn list_commit_ids_since(
        &self,
        project_id: &str,
        since_token: &[u8],
        limit: usize,
    ) -> crate::store::StoreResult<(Vec<crate::store::CommitId>, Vec<u8>, bool)> {
        self.inner
            .list_commit_ids_since(project_id, since_token, limit)
            .await
    }
    async fn resolve_commit_id_prefix(
        &self,
        project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::CommitId>> {
        self.inner
            .resolve_commit_id_prefix(project_id, min_id, max_id)
            .await
    }
    async fn get_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
    ) -> crate::store::StoreResult<Option<Vec<jj_server_common::backend::TreeEntry>>> {
        use std::sync::atomic::Ordering;
        self.tree_fetches.fetch_add(1, Ordering::SeqCst);
        if self.fail_next_fetch.swap(false, Ordering::SeqCst) {
            return Err(crate::store::StoreError::Unavailable(
                "injected transient fault".into(),
            ));
        }
        if self.pause_next_fetch.swap(false, Ordering::SeqCst) {
            let gate = self.active_block.lock().unwrap().clone();
            self.entered.notify_one();
            if let Some(gate) = gate {
                gate.notified().await;
            }
        }
        self.inner.get_tree(project_id, tree_id).await
    }
    async fn put_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
        entries: &[jj_server_common::backend::TreeEntry],
    ) -> crate::store::StoreResult<()> {
        self.inner.put_tree(project_id, tree_id, entries).await
    }
    async fn find_existing_trees(
        &self,
        project_id: &str,
        tree_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashSet<Vec<u8>>> {
        self.inner.find_existing_trees(project_id, tree_ids).await
    }
    async fn get_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
    ) -> crate::store::StoreResult<Option<String>> {
        self.symlink_fetches
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.get_symlink(project_id, symlink_id).await
    }
    async fn put_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
        target: &str,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_symlink(project_id, symlink_id, target).await
    }
    async fn find_existing_symlinks(
        &self,
        project_id: &str,
        symlink_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashSet<Vec<u8>>> {
        self.inner
            .find_existing_symlinks(project_id, symlink_ids)
            .await
    }
    async fn get_blob_record(
        &self,
        project_id: &str,
        blob_id: &[u8],
    ) -> crate::store::StoreResult<Option<crate::store::BlobRecord>> {
        self.inner.get_blob_record(project_id, blob_id).await
    }
    async fn get_blob_sizes_batch(
        &self,
        project_id: &str,
        blob_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashMap<Vec<u8>, u64>> {
        self.inner.get_blob_sizes_batch(project_id, blob_ids).await
    }
    async fn get_global_blob_record(
        &self,
        blob_id: &[u8],
    ) -> crate::store::StoreResult<Option<crate::store::BlobRecord>> {
        self.inner.get_global_blob_record(blob_id).await
    }
    async fn put_blob_record(
        &self,
        project_id: &str,
        record: &crate::store::BlobRecord,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_blob_record(project_id, record).await
    }
    async fn add_blob_replica_location(
        &self,
        blob_id: &[u8],
        location: &str,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .add_blob_replica_location(blob_id, location)
            .await
    }
    async fn get_operation(
        &self,
        repo_id: &str,
        op_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::Operation>> {
        self.inner.get_operation(repo_id, op_id).await
    }
    async fn get_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::Operation>> {
        self.inner
            .get_operation_for_project(repo_id, expected_project_id, op_id)
            .await
    }
    async fn put_operation(
        &self,
        repo_id: &str,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_operation(repo_id, op_id, op).await
    }
    async fn put_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
        require_dependencies_exist: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_operation_for_project(
                repo_id,
                expected_project_id,
                op_id,
                op,
                require_dependencies_exist,
            )
            .await
    }
    async fn resolve_operation_id_prefix(
        &self,
        repo_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .resolve_operation_id_prefix(repo_id, min_id, max_id)
            .await
    }
    async fn resolve_operation_id_prefix_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .resolve_operation_id_prefix_for_project(repo_id, expected_project_id, min_id, max_id)
            .await
    }
    async fn get_view(
        &self,
        repo_id: &str,
        view_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::View>> {
        self.inner.get_view(repo_id, view_id).await
    }
    async fn get_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::View>> {
        self.inner
            .get_view_for_project(repo_id, expected_project_id, view_id)
            .await
    }
    async fn has_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> crate::store::StoreResult<bool> {
        self.inner
            .has_view_for_project(repo_id, expected_project_id, view_id)
            .await
    }
    async fn put_view(
        &self,
        repo_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_view(repo_id, view_id, view).await
    }
    async fn put_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_view_for_project(repo_id, expected_project_id, view_id, view)
            .await
    }
    async fn get_op_heads(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<Option<Vec<crate::store::OpId>>> {
        self.inner.get_op_heads(repo_id).await
    }
    async fn update_op_heads(
        &self,
        repo_id: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner.update_op_heads(repo_id, old_ids, new_id).await
    }
    async fn update_op_heads_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        old_head_ids: &[Vec<u8>],
        new_head_id: &[u8],
        require_op_exists: bool,
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .update_op_heads_for_project(
                repo_id,
                expected_project_id,
                old_head_ids,
                new_head_id,
                require_op_exists,
            )
            .await
    }
    async fn publish_operation_atomic(
        &self,
        repo_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
        old_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .publish_operation_atomic(repo_id, view_id, view, op_id, op, old_ids)
            .await
    }
    async fn publish_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
        old_op_head_ids: &[Vec<u8>],
        require_dependencies_exist: bool,
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .publish_operation_for_project(
                repo_id,
                expected_project_id,
                view_id,
                view,
                op_id,
                op,
                old_op_head_ids,
                require_dependencies_exist,
            )
            .await
    }
    async fn compare_and_swap_op_heads(
        &self,
        repo_id: &str,
        expected_old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> crate::store::StoreResult<()> {
        self.inner
            .compare_and_swap_op_heads(repo_id, expected_old_ids, new_id)
            .await
    }
    async fn update_op_heads_cas_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        expected_exact_heads: &[Vec<u8>],
        new_head_id: &[u8],
        require_op_exists: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .update_op_heads_cas_for_project(
                repo_id,
                expected_project_id,
                expected_exact_heads,
                new_head_id,
                require_op_exists,
            )
            .await
    }
    async fn get_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<Option<jj_server_common::workspace::WorkspaceState>> {
        self.inner.get_workspace(repo_id, workspace_name).await
    }
    async fn get_repo_project_and_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<
        Option<(String, Option<jj_server_common::workspace::WorkspaceState>)>,
    > {
        self.inner
            .get_repo_project_and_workspace(repo_id, workspace_name)
            .await
    }
    async fn put_workspace_cas(
        &self,
        workspace: &jj_server_common::workspace::WorkspaceState,
        expected_operation_id: Option<&[u8]>,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_workspace_cas(workspace, expected_operation_id)
            .await
    }
    async fn put_workspace_cas_for_project(
        &self,
        expected_project_id: &str,
        workspace: &jj_server_common::workspace::WorkspaceState,
        expected_operation_id: Option<&[u8]>,
        require_operation_exists: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_workspace_cas_for_project(
                expected_project_id,
                workspace,
                expected_operation_id,
                require_operation_exists,
            )
            .await
    }
    async fn list_workspaces(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<Vec<jj_server_common::workspace::WorkspaceState>> {
        self.inner.list_workspaces(repo_id).await
    }
    async fn list_workspaces_page_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> crate::store::StoreResult<(Vec<jj_server_common::workspace::WorkspaceState>, bool)> {
        self.inner
            .list_workspaces_page_for_project(
                repo_id,
                expected_project_id,
                after_workspace_name,
                limit,
                max_bytes,
            )
            .await
    }
    async fn delete_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<bool> {
        self.inner.delete_workspace(repo_id, workspace_name).await
    }
    async fn delete_workspace_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<bool> {
        self.inner
            .delete_workspace_for_project(repo_id, expected_project_id, workspace_name)
            .await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commit_scope_singleflight_coalesces_cold_walks_and_recovers_on_leader_cancel() {
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use bytes::Bytes;
    use jj_server_common::backend::{File, TreeEntry, TreeValue, tree_value};
    use jj_server_common::v1::{ReadBlobRequest, ReadTreeRequest};
    use tokio_stream::StreamExt as _;

    use crate::auth::{CommitTokenAuthority, CommitTokenScope};
    use crate::hash_utils::{compute_git_tree_hash, try_compute_git_blob_hash};

    let meta = Arc::new(GatedWalkMeta::new());
    let store = Arc::new(CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    let h = harness(store);

    let authority =
        CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap();
    let root_hex = hex::encode(jj_server_common::ROOT_COMMIT_ID_BYTES);

    async fn seed_nested_project(
        store: &CompositeStore,
        project: &str,
        payload: &'static [u8],
    ) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
        store.register_project(project, None).await.unwrap();
        let blob_id = try_compute_git_blob_hash(payload).unwrap();
        store
            .put_file(project, &blob_id, Bytes::from_static(payload))
            .await
            .unwrap();
        let sub_entries = vec![TreeEntry {
            name: "leaf.txt".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: blob_id.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: Some(payload.len() as u64),
                })),
            }),
        }];
        let sub_tree_id = compute_git_tree_hash(&sub_entries).unwrap();
        store
            .put_tree(project, &sub_tree_id, &sub_entries)
            .await
            .unwrap();
        let root_entries = vec![TreeEntry {
            name: "dir".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::TreeId(sub_tree_id.clone())),
            }),
        }];
        let root_tree_id = compute_git_tree_hash(&root_entries).unwrap();
        store
            .put_tree(project, &root_tree_id, &root_entries)
            .await
            .unwrap();
        (root_tree_id, sub_tree_id, blob_id)
    }

    // 1. Concurrent cold-token ReadBlob + slow-path ReadTree coalesce into a single DAG walk.
    let proj_sf = unique("proj-sf-coalesce");
    let (root_sf, sub_sf, blob_sf) =
        seed_nested_project(&h.store, &proj_sf, b"coalesced-bytes").await;
    let (tok_sf, _) = authority
        .mint(
            &proj_sf,
            &root_hex,
            Some(&hex::encode(&root_sf)),
            None,
            Some(300),
            "bot",
        )
        .unwrap();
    let scope_sf = CommitTokenScope::from(&authority.verify(&tok_sf).unwrap());

    meta.tree_fetches.store(0, Ordering::SeqCst);
    meta.arm_pause();

    let svc = h.svc.clone();
    let p = proj_sf.clone();
    let bhex = hex::encode(&blob_sf);
    let sc = scope_sf.clone();
    let leader = tokio::spawn(async move {
        let mut req = Request::new(ReadBlobRequest {
            project_id: p,
            object_id: bhex,
            offset: 0,
            length: 0,
            path: None,
        });
        req.extensions_mut().insert(sc);
        let mut s = svc.read_blob(req).await.unwrap().into_inner();
        let frame = s.next().await.unwrap().unwrap();
        frame.chunk
    });

    tokio::time::timeout(Duration::from_secs(5), meta.entered.notified())
        .await
        .expect("leader should enter first get_tree");

    let mut blob_waiters = Vec::new();
    for _ in 0..6 {
        let svc = h.svc.clone();
        let p = proj_sf.clone();
        let bhex = hex::encode(&blob_sf);
        let sc = scope_sf.clone();
        blob_waiters.push(tokio::spawn(async move {
            let mut req = Request::new(ReadBlobRequest {
                project_id: p,
                object_id: bhex,
                offset: 0,
                length: 0,
                path: None,
            });
            req.extensions_mut().insert(sc);
            let mut s = svc.read_blob(req).await.unwrap().into_inner();
            let frame = s.next().await.unwrap().unwrap();
            frame.chunk
        }));
    }
    let tree_waiter = {
        let svc = h.svc.clone();
        let p = proj_sf.clone();
        let shex = hex::encode(&sub_sf);
        let sc = scope_sf.clone();
        tokio::spawn(async move {
            let mut req = Request::new(ReadTreeRequest {
                project_id: p,
                tree_id: shex,
                path: None,
            });
            req.extensions_mut().insert(sc);
            svc.read_tree(req).await.unwrap().into_inner()
        })
    };

    // Give waiters time to hit the singleflight map; no second DAG walk may start.
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        meta.tree_fetches.load(Ordering::SeqCst),
        1,
        "concurrent cold-scope callers must wait on the in-flight walk"
    );

    meta.release.notify_waiters();

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), leader)
            .await
            .unwrap()
            .unwrap(),
        b"coalesced-bytes"
    );
    for waiter in blob_waiters {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), waiter)
                .await
                .unwrap()
                .unwrap(),
            b"coalesced-bytes"
        );
    }
    let tree_resp = tokio::time::timeout(Duration::from_secs(5), tree_waiter)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tree_resp.entries.len(), 1);
    assert_eq!(
        meta.tree_fetches.load(Ordering::SeqCst),
        3,
        "expected exactly 2 get_tree calls for 1 DAG walk (root + sub) plus 1 for ReadTree response"
    );
    assert!(
        h.svc
            .inner
            .commit_scope_in_flight
            .lock()
            .unwrap()
            .is_empty()
    );

    // 2. Cancelling the leader cleanly unblocks waiting callers to elect a new leader and succeed.
    let proj_cancel = unique("proj-sf-cancel");
    let (root_cancel, _sub_cancel, blob_cancel) =
        seed_nested_project(&h.store, &proj_cancel, b"after-cancel").await;
    let (tok_cancel, _) = authority
        .mint(
            &proj_cancel,
            &root_hex,
            Some(&hex::encode(&root_cancel)),
            None,
            Some(300),
            "bot",
        )
        .unwrap();
    let scope_cancel = CommitTokenScope::from(&authority.verify(&tok_cancel).unwrap());

    meta.tree_fetches.store(0, Ordering::SeqCst);
    meta.arm_pause();

    let cancelled_leader = {
        let svc = h.svc.clone();
        let p = proj_cancel.clone();
        let bhex = hex::encode(&blob_cancel);
        let sc = scope_cancel.clone();
        tokio::spawn(async move {
            let mut req = Request::new(ReadBlobRequest {
                project_id: p,
                object_id: bhex,
                offset: 0,
                length: 0,
                path: None,
            });
            req.extensions_mut().insert(sc);
            let _ = svc.read_blob(req).await;
        })
    };

    tokio::time::timeout(Duration::from_secs(5), meta.entered.notified())
        .await
        .expect("leader should block inside first get_tree");

    let mut recovering_waiters = Vec::new();
    for _ in 0..2 {
        let svc = h.svc.clone();
        let p = proj_cancel.clone();
        let bhex = hex::encode(&blob_cancel);
        let sc = scope_cancel.clone();
        recovering_waiters.push(tokio::spawn(async move {
            let mut req = Request::new(ReadBlobRequest {
                project_id: p,
                object_id: bhex,
                offset: 0,
                length: 0,
                path: None,
            });
            req.extensions_mut().insert(sc);
            let mut s = svc.read_blob(req).await.unwrap().into_inner();
            let frame = s.next().await.unwrap().unwrap();
            frame.chunk
        }));
    }

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(meta.tree_fetches.load(Ordering::SeqCst), 1);

    // Cancel the leader without releasing its gate; waiters must unblock and complete the walk.
    cancelled_leader.abort();
    let join_err = cancelled_leader.await.unwrap_err();
    assert!(join_err.is_cancelled());

    for waiter in recovering_waiters {
        let chunk = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("waiter must unblock after leader cancellation")
            .unwrap();
        assert_eq!(chunk, b"after-cancel");
    }
    assert!(
        h.svc
            .inner
            .commit_scope_in_flight
            .lock()
            .unwrap()
            .is_empty()
    );

    // 3. Errors during a walk are never cached; the next request retries and succeeds.
    let proj_err = unique("proj-sf-err");
    let (root_err, _sub_err, blob_err) =
        seed_nested_project(&h.store, &proj_err, b"after-transient-err").await;
    let (tok_err, _) = authority
        .mint(
            &proj_err,
            &root_hex,
            Some(&hex::encode(&root_err)),
            None,
            Some(300),
            "bot",
        )
        .unwrap();
    let scope_err = CommitTokenScope::from(&authority.verify(&tok_err).unwrap());

    meta.fail_next_fetch.store(true, Ordering::SeqCst);
    let mut first_req = Request::new(ReadBlobRequest {
        project_id: proj_err.clone(),
        object_id: hex::encode(&blob_err),
        offset: 0,
        length: 0,
        path: None,
    });
    first_req.extensions_mut().insert(scope_err.clone());
    assert_eq!(
        h.svc.read_blob(first_req).await.unwrap_err().code(),
        Code::Unavailable
    );

    let mut retry_req = Request::new(ReadBlobRequest {
        project_id: proj_err,
        object_id: hex::encode(&blob_err),
        offset: 0,
        length: 0,
        path: None,
    });
    retry_req.extensions_mut().insert(scope_err);
    let mut s = h.svc.read_blob(retry_req).await.unwrap().into_inner();
    assert_eq!(
        s.next().await.unwrap().unwrap().chunk,
        b"after-transient-err"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_tree_rejects_repeated_symlink_amplification_under_max_message_bytes() {
    use jj_server_common::backend::{TreeEntry, TreeValue, tree_value};
    use jj_server_common::v1::ReadTreeRequest;

    use crate::hash_utils::try_compute_git_blob_hash;

    let store = Arc::new(CompositeStore::in_memory());
    let index_dir = tempfile::tempdir().unwrap();
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone()),
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: Some(index_dir.path().to_path_buf()),
            max_message_bytes: 2048,
            ..WorkspacesConfig::default()
        },
    );

    let project = unique("proj-rt-sym-cap");
    store.register_project(&project, None).await.unwrap();

    let target = "t".repeat(1024);
    let sym_id = try_compute_git_blob_hash(target.as_bytes()).unwrap();
    store.put_symlink(&project, &sym_id, &target).await.unwrap();

    // A single symlink entry fits comfortably inside the 2048-byte limit.
    let small_tree_id = vec![0x61; jj_server_common::TREE_ID_LENGTH];
    store
        .put_tree(
            &project,
            &small_tree_id,
            &[TreeEntry {
                name: "one".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::SymlinkId(sym_id.clone())),
                }),
            }],
        )
        .await
        .unwrap();
    let ok = svc
        .read_tree(Request::new(ReadTreeRequest {
            project_id: project.clone(),
            tree_id: hex::encode(&small_tree_id),
            path: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ok.entries.len(), 1);
    assert_eq!(ok.entries[0].symlink_target.len(), 1024);

    // Repeated references to the same symlink target must fail fast with ResourceExhausted.
    let big_tree_id = vec![0x62; jj_server_common::TREE_ID_LENGTH];
    let repeated_entries: Vec<TreeEntry> = (0..8)
        .map(|i| TreeEntry {
            name: format!("link-{i}"),
            value: Some(TreeValue {
                value: Some(tree_value::Value::SymlinkId(sym_id.clone())),
            }),
        })
        .collect();
    store
        .put_tree(&project, &big_tree_id, &repeated_entries)
        .await
        .unwrap();

    let err = svc
        .read_tree(Request::new(ReadTreeRequest {
            project_id: project.clone(),
            tree_id: hex::encode(&big_tree_id),
            path: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);

    // Distinct large symlinks (>32) must also fail fast with ResourceExhausted during incremental
    // prefetch and short-circuit before fetching every symlink.
    let meta = Arc::new(GatedWalkMeta::new());
    let counted_store = Arc::new(CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    let counted_index_dir = tempfile::tempdir().unwrap();
    let counted_svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(counted_store.clone()),
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: Some(counted_index_dir.path().to_path_buf()),
            max_message_bytes: 10_000,
            ..WorkspacesConfig::default()
        },
    );
    let distinct_project = unique("proj-rt-distinct-sym-cap");
    counted_store
        .register_project(&distinct_project, None)
        .await
        .unwrap();

    const NUM_DISTINCT_SYMLINKS: usize = 80;
    let mut distinct_entries = Vec::with_capacity(NUM_DISTINCT_SYMLINKS);
    for i in 0..NUM_DISTINCT_SYMLINKS {
        let distinct_target = format!("target-{i:04}-{}", "z".repeat(1024));
        let distinct_sym_id = try_compute_git_blob_hash(distinct_target.as_bytes()).unwrap();
        counted_store
            .put_symlink(&distinct_project, &distinct_sym_id, &distinct_target)
            .await
            .unwrap();
        distinct_entries.push(TreeEntry {
            name: format!("sym-{i:02}"),
            value: Some(TreeValue {
                value: Some(tree_value::Value::SymlinkId(distinct_sym_id)),
            }),
        });
    }
    let distinct_tree_id = vec![0x63; jj_server_common::TREE_ID_LENGTH];
    counted_store
        .put_tree(&distinct_project, &distinct_tree_id, &distinct_entries)
        .await
        .unwrap();

    meta.symlink_fetches
        .store(0, std::sync::atomic::Ordering::SeqCst);
    let distinct_err = counted_svc
        .read_tree(Request::new(ReadTreeRequest {
            project_id: distinct_project,
            tree_id: hex::encode(&distinct_tree_id),
            path: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(distinct_err.code(), Code::ResourceExhausted);
    let fetches = meta
        .symlink_fetches
        .load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        fetches > 0 && fetches < NUM_DISTINCT_SYMLINKS,
        "expected incremental symlink prefetch to short-circuit before all {NUM_DISTINCT_SYMLINKS} fetches, got {fetches}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_scoped_caller_without_scope_rejected_on_read_rpcs() {
    use jj_server_common::v1::{ReadBlobRequest, ReadTreeRequest};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-missing-scope");
    h.store.register_project(&project, None).await.unwrap();

    let commit_identity = CallerIdentity {
        subject: "bot".into(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: true,
        kind: CallerKind::CommitScoped,
    };

    let mut tree_req = Request::new(ReadTreeRequest {
        project_id: project.clone(),
        tree_id: jj_server_common::EMPTY_TREE_ID_HEX.to_string(),
        path: None,
    });
    tree_req.extensions_mut().insert(commit_identity.clone());
    assert_eq!(
        h.svc.read_tree(tree_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    let mut blob_req = Request::new(ReadBlobRequest {
        project_id: project.clone(),
        object_id: "aa".repeat(jj_server_common::FILE_ID_LENGTH),
        offset: 0,
        length: 0,
        path: None,
    });
    blob_req.extensions_mut().insert(commit_identity.clone());
    assert_eq!(
        h.svc.read_blob(blob_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    let mut checkout_req = Request::new(CheckoutRequest {
        project_id: project,
        repo_id: String::new(),
        from_tree_id: String::new(),
        to_commit_id: hex::encode(jj_server_common::ROOT_COMMIT_ID_BYTES),
    });
    checkout_req.extensions_mut().insert(commit_identity);
    assert_eq!(
        h.svc.checkout(checkout_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repo_cache_defaults_to_disabled_and_invalidates_on_delete_when_enabled() {
    assert_eq!(WorkspacesConfig::default().repo_cache_entries, 0);

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone()),
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: Some(dir.path().to_path_buf()),
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let admin = svc.admin_service();
    let project = unique("proj-rc");
    let repo = unique("repo-rc");
    store.register_project(&project, None).await.unwrap();

    let ws = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    svc.query(Request::new(QueryRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![],
    }))
    .await
    .unwrap();

    // Delete via Admin, recreate, and ensure no stale index ENOENT occurs.
    admin
        .delete_repository(Request::new(DeleteRepositoryRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
        }))
        .await
        .unwrap();
    let reopened = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project,
            repo_id: repo,
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reopened.workspace_id, ws);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repo_cache_isolates_callers_handles_consecutive_actions_and_backend_delete() {
    use jj_server_common::backend::DeleteRepositoryRequest as BackendDeleteRequest;
    use jj_server_common::backend::backend_service_server::BackendService as _;

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(CompositeStore::in_memory());
    let authorizer = AuthorizedStoreFactory::new(store.clone());
    let svc = JjServerWorkspacesService::new(
        authorizer.clone(),
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: Some(dir.path().to_path_buf()),
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let backend = crate::backend::JjServerBackendService::with_authorized_store(
        authorizer,
        ServerMetrics::new(),
    )
    .with_workspace_repo_cleanup(svc.repo_cleanup());

    let project = unique("proj-rc-iso");
    let repo = unique("repo-rc-iso");
    store.register_project(&project, None).await.unwrap();

    let caller_a = CallerIdentity {
        subject: "actor/ns/alice".into(),
        actor_uid: Some("uid-a1".into()),
        actor_name: Some("alice".into()),
        atespace: Some("ns".into()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };
    // Same subject, author_name, and atespace as caller_a, differing only in actor_uid.
    let caller_diff_uid = CallerIdentity {
        actor_uid: Some("uid-a2".into()),
        ..caller_a.clone()
    };
    // Same subject, actor_uid, and atespace as caller_diff_uid, differing only in actor_name.
    let caller_diff_name = CallerIdentity {
        actor_name: Some("alice-alt".into()),
        ..caller_diff_uid.clone()
    };
    // Same author_name ("alice") and actor_uid as caller_a, differing in subject.
    let caller_same_author_diff_sub = CallerIdentity {
        subject: "actor/ns/alice-other".into(),
        ..caller_a.clone()
    };

    let mut open_req = Request::new(OpenWorkspaceRequest {
        project_id: project.clone(),
        repo_id: repo.clone(),
        name: "default".into(),
        base_commit_id: String::new(),
    });
    open_req.extensions_mut().insert(caller_a.clone());
    let ws = svc
        .open_workspace(open_req)
        .await
        .unwrap()
        .into_inner()
        .workspace_id;

    let run_commit = |caller: CallerIdentity, msg: &str| {
        let svc = svc.clone();
        let ws = ws.clone();
        let msg = msg.to_string();
        async move {
            let mut req = Request::new(RunActionsRequest {
                workspace_id: ws,
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: msg,
                    paths: vec![],
                }))],
                inline_changes: vec![],
            });
            req.extensions_mut().insert(caller);
            svc.run_actions(req).await.unwrap().into_inner()
        }
    };

    // Consecutive RunActions by the same caller hit RepoCache, advance CasOpHeadsStore,
    // and overwrite the single LRU slot without leaking dead operation heads.
    let r1 = run_commit(caller_a.clone(), "alice 1").await;
    assert_eq!(svc.inner.repo_cache.len(), 1);
    assert_eq!(svc.inner.repo_cache.hits(), 0);

    let r2 = run_commit(caller_a.clone(), "alice 2").await;
    assert_eq!(
        svc.inner.repo_cache.hits(),
        1,
        "2nd RunActions must hit RepoCache"
    );
    assert_eq!(
        svc.inner.repo_cache.len(),
        1,
        "advancing op_id must overwrite the single LRU entry instead of leaking dead heads"
    );
    assert_ne!(r1.operation_id, r2.operation_id);

    let r3 = run_commit(caller_a.clone(), "alice 3").await;
    assert_eq!(
        svc.inner.repo_cache.hits(),
        2,
        "3rd RunActions must hit RepoCache"
    );
    assert_eq!(svc.inner.repo_cache.len(), 1);
    assert_ne!(r2.operation_id, r3.operation_id);

    let live_heads = store.get_op_heads(&repo).await.unwrap();
    assert_eq!(live_heads.len(), 1);
    assert_eq!(hex::encode(&live_heads[0]), r3.operation_id);
    let stored_c2 = store
        .get_commit(&project, &hex::decode(&r2.created_commit_id).unwrap())
        .await
        .unwrap();
    assert_eq!(
        stored_c2.parent_commit_ids,
        vec![hex::decode(&r1.created_commit_id).unwrap()],
        "cached commit must chain onto the previous commit via CasOpHeadsStore"
    );
    let stored_c3 = store
        .get_commit(&project, &hex::decode(&r3.created_commit_id).unwrap())
        .await
        .unwrap();
    assert_eq!(
        stored_c3.parent_commit_ids,
        vec![hex::decode(&r2.created_commit_id).unwrap()]
    );

    // Caller differing only in actor_uid must miss caller_a's entry and stamp its own actor_uid.
    let r_uid = run_commit(caller_diff_uid.clone(), "diff uid 1").await;
    assert_eq!(svc.inner.repo_cache.hits(), 2);
    assert_eq!(svc.inner.repo_cache.len(), 2);
    let r_uid_2 = run_commit(caller_diff_uid, "diff uid 2").await;
    assert_eq!(svc.inner.repo_cache.hits(), 3);
    assert_eq!(svc.inner.repo_cache.len(), 2);
    assert_ne!(r_uid.operation_id, r_uid_2.operation_id);

    // Caller differing only in actor_name must miss and stamp its own author name.
    let r_name = run_commit(caller_diff_name, "diff actor_name").await;
    assert_eq!(svc.inner.repo_cache.hits(), 3);
    assert_eq!(svc.inner.repo_cache.len(), 3);

    // Caller sharing author_name ("alice") with a different subject must miss and stamp its own actor-sub.
    let r_sub = run_commit(caller_same_author_diff_sub, "same author diff sub").await;
    assert_eq!(svc.inner.repo_cache.hits(), 3);
    assert_eq!(svc.inner.repo_cache.len(), 4);

    let stored_r1 = store
        .get_commit(&project, &hex::decode(&r1.created_commit_id).unwrap())
        .await
        .unwrap();
    let stored_r_uid = store
        .get_commit(&project, &hex::decode(&r_uid.created_commit_id).unwrap())
        .await
        .unwrap();
    let stored_r_name = store
        .get_commit(&project, &hex::decode(&r_name.created_commit_id).unwrap())
        .await
        .unwrap();
    let stored_r_sub = store
        .get_commit(&project, &hex::decode(&r_sub.created_commit_id).unwrap())
        .await
        .unwrap();

    assert_eq!(
        stored_r1
            .external_ids
            .get(ACTOR_UID_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(b"uid-a1".as_slice())
    );
    assert_eq!(
        stored_r_uid
            .external_ids
            .get(ACTOR_UID_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(b"uid-a2".as_slice())
    );
    let stored_r_name_wc = store
        .get_commit(&project, &hex::decode(&r_name.wc_commit_id).unwrap())
        .await
        .unwrap();
    assert_eq!(
        stored_r_name.committer.as_ref().map(|c| c.name.as_str()),
        Some("alice-alt")
    );
    assert_eq!(
        stored_r_name_wc.author.as_ref().map(|a| a.name.as_str()),
        Some("alice-alt")
    );
    assert_eq!(
        stored_r_sub
            .external_ids
            .get(ACTOR_SUB_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(b"actor/ns/alice-other".as_slice())
    );

    // BackendService::delete_repository invokes WorkspaceRepoCleanup, evicts all callers,
    // and lets a subsequent reopen succeed cleanly.
    backend
        .delete_repository(Request::new(BackendDeleteRequest {
            repo_id: repo.clone(),
            project_id: Some(project.clone()),
        }))
        .await
        .unwrap();
    assert_eq!(svc.inner.repo_cache.len(), 0);
    let reopened = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project,
            repo_id: repo,
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reopened.workspace_id, ws);
}

#[tokio::test]
async fn delete_repository_reresolves_rebound_project_under_lock() {
    use jj_server_common::backend::DeleteRepositoryRequest as BackendDeleteRequest;
    use jj_server_common::backend::backend_service_server::BackendService as _;

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(CompositeStore::in_memory());
    let authorizer = AuthorizedStoreFactory::new(store.clone());
    let svc = JjServerWorkspacesService::new(
        authorizer.clone(),
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: Some(dir.path().to_path_buf()),
            repo_cache_entries: 0,
            ..WorkspacesConfig::default()
        },
    );
    let admin = svc.admin_service();
    let cleanup = svc.repo_cleanup();
    let backend = crate::backend::JjServerBackendService::with_authorized_store(
        authorizer,
        ServerMetrics::new(),
    )
    .with_workspace_repo_cleanup(cleanup.clone());

    let proj_a = unique("proj-rebind-a");
    let proj_b = unique("proj-rebind-b");
    store.register_project(&proj_a, None).await.unwrap();
    store.register_project(&proj_b, None).await.unwrap();

    // 1) BackendService::delete_repository re-resolves project after acquiring delete lock.
    let repo_backend = unique("repo-rebind-be");
    store
        .register_repo_in_project(&repo_backend, Some(&proj_a), None)
        .await
        .unwrap();
    let guard = cleanup.lock_repo_for_delete(&repo_backend).await.unwrap();
    let backend_clone = backend.clone();
    let repo_be_clone = repo_backend.clone();
    let del_task = tokio::spawn(async move {
        backend_clone
            .delete_repository(Request::new(BackendDeleteRequest {
                repo_id: repo_be_clone,
                project_id: None,
            }))
            .await
    });
    // Let the spawned delete run its pre-lock resolve_repo_project and park on the mutex.
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    assert!(!del_task.is_finished());

    // Rebind the repo to proj_b and populate proj_b's replica-local index directory.
    assert!(
        store
            .delete_repository(&repo_backend, Some(&proj_a))
            .await
            .unwrap()
    );
    store
        .register_repo_in_project(&repo_backend, Some(&proj_b), None)
        .await
        .unwrap();
    let proj_b_index = super::engine::repo_index_dir(dir.path(), &proj_b, &repo_backend);
    std::fs::create_dir_all(&proj_b_index).unwrap();
    std::fs::write(proj_b_index.join("marker"), b"stale").unwrap();
    drop(guard);

    let resp = del_task.await.unwrap().unwrap().into_inner();
    assert!(resp.existed);
    assert!(
        !proj_b_index.exists(),
        "BackendService::delete_repository must clean up the rebound project's index dir"
    );

    // 2) JjServerAdminService::delete_repository re-resolves project after acquiring write lock.
    let repo_admin = unique("repo-rebind-adm");
    store
        .register_repo_in_project(&repo_admin, Some(&proj_a), None)
        .await
        .unwrap();
    let guard = svc
        .inner
        .repo_write_locks
        .lock_repo_write(&repo_admin)
        .await
        .unwrap();
    let admin_clone = admin.clone();
    let repo_adm_clone = repo_admin.clone();
    let admin_del_task = tokio::spawn(async move {
        admin_clone
            .delete_repository(Request::new(DeleteRepositoryRequest {
                repo_id: repo_adm_clone,
                project_id: String::new(),
            }))
            .await
    });
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    assert!(!admin_del_task.is_finished());

    assert!(
        store
            .delete_repository(&repo_admin, Some(&proj_a))
            .await
            .unwrap()
    );
    store
        .register_repo_in_project(&repo_admin, Some(&proj_b), None)
        .await
        .unwrap();
    let admin_proj_b_index = super::engine::repo_index_dir(dir.path(), &proj_b, &repo_admin);
    std::fs::create_dir_all(&admin_proj_b_index).unwrap();
    std::fs::write(admin_proj_b_index.join("marker"), b"stale").unwrap();
    drop(guard);

    let admin_resp = admin_del_task.await.unwrap().unwrap().into_inner();
    assert!(admin_resp.deleted);
    assert!(
        !admin_proj_b_index.exists(),
        "Admin::delete_repository must clean up the rebound project's index dir"
    );
}

#[test]
fn args_may_contain_commit_hex_matches_only_full_length_hex_runs() {
    let full_lower = "0123456789abcdef".repeat(2) + "01234567";
    let full_upper = full_lower.to_ascii_uppercase();
    assert_eq!(full_lower.len(), jj_server_common::COMMIT_ID_LENGTH * 2);

    assert!(!super::args_may_contain_commit_hex(&[]));
    assert!(!super::args_may_contain_commit_hex(&[
        "status".into(),
        "-r".into(),
        "@ | main".into(),
    ]));
    assert!(!super::args_may_contain_commit_hex(&[
        "-r".into(),
        full_lower[..full_lower.len() - 1].into(),
    ]));
    // Non-hex character splitting two 20-char runs must not match.
    assert!(!super::args_may_contain_commit_hex(&[format!(
        "{}g{}",
        &full_lower[..20],
        &full_lower[20..]
    )]));

    assert!(super::args_may_contain_commit_hex(std::slice::from_ref(
        &full_lower
    )));
    assert!(super::args_may_contain_commit_hex(std::slice::from_ref(
        &full_upper
    )));
    assert!(super::args_may_contain_commit_hex(&[
        "-r".into(),
        format!("ancestors({full_lower}, 2)"),
    ]));
    assert!(super::args_may_contain_commit_hex(&[format!(
        "--from={full_upper}"
    )]));
}

#[test]
fn is_index_store_not_found_matches_only_not_found_index_store_errors() {
    use jj_lib::index_store::IndexStoreError;
    use jj_lib::repo::RepoLoaderError;
    use jj_lib::transaction::TransactionCommitError;

    let read_not_found = IndexStoreError::Read(Box::new(std::io::Error::new(
        std::io::ErrorKind::NotFound,
        "reaped op_links",
    )));
    assert!(super::engine::is_index_store_not_found(&read_not_found));
    assert!(super::engine::is_index_store_not_found(
        &RepoLoaderError::IndexStore(read_not_found)
    ));

    let write_not_found = IndexStoreError::Write(Box::new(std::io::Error::new(
        std::io::ErrorKind::NotFound,
        "reaped index_dir",
    )));
    assert!(super::engine::is_index_store_not_found(&write_not_found));
    assert!(super::engine::is_index_store_not_found(
        &TransactionCommitError::IndexStore(write_not_found)
    ));

    let write_perm_denied = IndexStoreError::Write(Box::new(std::io::Error::new(
        std::io::ErrorKind::PermissionDenied,
        "read-only fs",
    )));
    assert!(!super::engine::is_index_store_not_found(&write_perm_denied));

    let plain_not_found = std::io::Error::new(std::io::ErrorKind::NotFound, "unrelated");
    assert!(!super::engine::is_index_store_not_found(&plain_not_found));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repo_cache_self_heals_after_reaped_index_dir_and_respects_epoch_in_cache_repo() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone()),
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: Some(dir.path().to_path_buf()),
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let project = unique("proj-reap");
    let repo = unique("repo-reap");
    store.register_project(&project, None).await.unwrap();

    let ws = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;

    let run_commit = |msg: &str| {
        let svc = svc.clone();
        let ws = ws.clone();
        let msg = msg.to_string();
        async move {
            svc.run_actions(Request::new(RunActionsRequest {
                workspace_id: ws,
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: msg,
                    paths: vec![],
                }))],
                inline_changes: vec![],
            }))
            .await
        }
    };

    // Populate RepoCache and on-disk index_dir.
    run_commit("before reap").await.unwrap();
    assert_eq!(svc.inner.repo_cache.len(), 1);
    let idx_dir = super::engine::repo_index_dir(dir.path(), &project, &repo);
    assert!(idx_dir.is_dir());

    // Simulate an external temp-dir reaper deleting index_dir while the repo stays cached.
    std::fs::remove_dir_all(&idx_dir).unwrap();
    assert!(!idx_dir.exists());

    // The cached handle fails with IndexStoreError::Write(NotFound) and self-evicts.
    let err = run_commit("hit reaped cache")
        .await
        .expect_err("cached repo with reaped index_dir must fail on write_index");
    assert_eq!(err.code(), Code::Internal);
    assert_eq!(
        svc.inner.repo_cache.len(),
        0,
        "IndexStoreError(NotFound) must evict the broken cached repo"
    );

    // Next attempt misses RepoCache, recreates index_dir, rebuilds the index, and succeeds.
    run_commit("after self-heal")
        .await
        .expect("next attempt after eviction must rebuild index_dir cleanly");
    assert!(idx_dir.is_dir());
    assert_eq!(svc.inner.repo_cache.len(), 1);
    let hits_before = svc.inner.repo_cache.hits();
    run_commit("steady state hit").await.unwrap();
    assert_eq!(svc.inner.repo_cache.hits(), hits_before + 1);

    // Verify ctx.cache_repo refuses to re-insert across an invalidation epoch bump.
    let ctx = svc.read_context(None, &repo, "epoch check").await.unwrap();
    let stale_epoch = ctx.cache_epoch();
    let loaded = super::engine::run_jj_blocking({
        let ctx = ctx.clone();
        move || async move {
            let r = ctx.load_single_head_readonly().await?;
            // Bump epoch while holding the loaded repo.
            ctx.repo_cache.invalidate_repo(&ctx.repo_id);
            assert_eq!(ctx.repo_cache.len(), 0);
            ctx.cache_repo(&r, stale_epoch);
            assert_eq!(
                ctx.repo_cache.len(),
                0,
                "cache_repo must not re-insert after epoch bump"
            );
            Ok(())
        }
    })
    .await;
    loaded.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_repository_cleanup_scopes_projects_and_guards_metrics_on_nonexistent() {
    use jj_server_common::backend::DeleteRepositoryRequest as BackendDeleteRequest;
    use jj_server_common::backend::backend_service_server::BackendService as _;

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(CompositeStore::in_memory());
    let authorizer = AuthorizedStoreFactory::new(store.clone());
    let metrics = ServerMetrics::new();
    let svc = JjServerWorkspacesService::new(
        authorizer.clone(),
        metrics.clone(),
        WorkspacesConfig {
            index_dir: Some(dir.path().to_path_buf()),
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let admin = svc.admin_service();
    let cleanup = svc.repo_cleanup();
    let backend_metrics = ServerMetrics::new();
    let backend = crate::backend::JjServerBackendService::with_authorized_store(
        authorizer,
        backend_metrics.clone(),
    )
    .with_workspace_repo_cleanup(cleanup.clone());

    let proj_a = unique("proj-scope-a");
    let proj_b = unique("proj-scope-b");
    store.register_project(&proj_a, None).await.unwrap();
    store.register_project(&proj_b, None).await.unwrap();

    // 1) Admin & Backend delete_repository on a non-existent repo must not clear active_workspaces.
    let ghost_repo = unique("repo-ghost");
    metrics.record_workspace_upsert(&ghost_repo, "default");
    backend_metrics.record_workspace_upsert(&ghost_repo, "default");
    assert_eq!(metrics.snapshot().active_workspaces, 1);
    assert_eq!(backend_metrics.snapshot().active_workspaces, 1);
    let resp = admin
        .delete_repository(Request::new(DeleteRepositoryRequest {
            project_id: proj_a.clone(),
            repo_id: ghost_repo.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!resp.deleted);
    assert_eq!(
        metrics.snapshot().active_workspaces,
        1,
        "Admin deleted=false must not invoke record_repository_deleted"
    );
    let backend_ghost = backend
        .delete_repository(Request::new(BackendDeleteRequest {
            repo_id: ghost_repo,
            project_id: Some(proj_a.clone()),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!backend_ghost.existed);
    assert_eq!(
        backend_metrics.snapshot().active_workspaces,
        1,
        "Backend existed=false must not invoke record_repository_deleted"
    );

    // 2) Project mismatch on Admin & Backend delete must preserve live proj_b index and cache.
    let repo_mismatch = unique("repo-mismatch");
    let ws_b = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: proj_b.clone(),
            repo_id: repo_mismatch.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    svc.query(Request::new(QueryRequest {
        workspace_id: ws_b.clone(),
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![],
    }))
    .await
    .unwrap();
    let proj_b_idx = super::engine::repo_index_dir(dir.path(), &proj_b, &repo_mismatch);
    assert!(proj_b_idx.is_dir());
    let cache_len_before = svc.inner.repo_cache.len();
    assert!(cache_len_before >= 1);

    let err_admin = admin
        .delete_repository(Request::new(DeleteRepositoryRequest {
            project_id: proj_a.clone(),
            repo_id: repo_mismatch.clone(),
        }))
        .await
        .expect_err("Admin delete with mismatched project_id must fail");
    assert_eq!(err_admin.code(), Code::FailedPrecondition);
    assert!(
        proj_b_idx.is_dir(),
        "mismatched Admin delete must not remove proj_b live index dir"
    );
    assert_eq!(svc.inner.repo_cache.len(), cache_len_before);

    let err_backend = backend
        .delete_repository(Request::new(BackendDeleteRequest {
            repo_id: repo_mismatch.clone(),
            project_id: Some(proj_a.clone()),
        }))
        .await
        .expect_err("Backend delete with mismatched project_id must fail");
    assert_eq!(err_backend.code(), Code::FailedPrecondition);
    assert!(
        proj_b_idx.is_dir(),
        "mismatched Backend delete must not remove proj_b live index dir"
    );
    assert_eq!(svc.inner.repo_cache.len(), cache_len_before);

    // 3) Cleanup must not delete a live index directory if repo was concurrently re-registered
    // under another project, even when the other project is cached or passed as a candidate.
    let repo_rereg = unique("repo-rereg");
    svc.open_workspace(Request::new(OpenWorkspaceRequest {
        project_id: proj_b.clone(),
        repo_id: repo_rereg.clone(),
        name: "default".into(),
        base_commit_id: String::new(),
    }))
    .await
    .unwrap();
    let rereg_b_idx = super::engine::repo_index_dir(dir.path(), &proj_b, &repo_rereg);
    let rereg_a_idx = super::engine::repo_index_dir(dir.path(), &proj_a, &repo_rereg);
    std::fs::create_dir_all(&rereg_a_idx).unwrap();
    std::fs::write(rereg_a_idx.join("stale"), b"a").unwrap();
    assert!(rereg_b_idx.is_dir());

    let guard = cleanup.lock_repo_for_delete(&repo_rereg).await.unwrap();
    cleanup
        .cleanup_deleted_repo_locked(
            &guard,
            &repo_rereg,
            true,
            Some(&proj_a),
            &[proj_a.clone(), proj_b.clone()],
        )
        .await;
    drop(guard);
    assert!(
        !rereg_a_idx.exists(),
        "stale proj_a index dir must be cleaned"
    );
    assert!(
        rereg_b_idx.is_dir(),
        "live proj_b index dir must NOT be deleted during proj_a cleanup"
    );

    // Same protection when expected_project is None and repo is currently live in proj_b.
    std::fs::create_dir_all(&rereg_a_idx).unwrap();
    let guard = cleanup.lock_repo_for_delete(&repo_rereg).await.unwrap();
    cleanup
        .cleanup_deleted_repo_locked(
            &guard,
            &repo_rereg,
            true,
            None,
            &[proj_a.clone(), proj_b.clone()],
        )
        .await;
    drop(guard);
    assert!(!rereg_a_idx.exists());
    assert!(
        rereg_b_idx.is_dir(),
        "live proj_b index dir must NOT be deleted when repo is currently live in proj_b"
    );

    // 4) Idempotent Backend delete with explicit expected_project_id still cleans stale index dir
    // when repo was already deleted on another replica (pre_lock=None, post_lock=None).
    let repo_idem = unique("repo-idem");
    let idem_a_idx = super::engine::repo_index_dir(dir.path(), &proj_a, &repo_idem);
    std::fs::create_dir_all(&idem_a_idx).unwrap();
    std::fs::write(idem_a_idx.join("stale"), b"idem").unwrap();
    let idem_resp = backend
        .delete_repository(Request::new(BackendDeleteRequest {
            repo_id: repo_idem,
            project_id: Some(proj_a),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!idem_resp.existed);
    assert!(
        !idem_a_idx.exists(),
        "idempotent Backend delete with expected_project_id must clean stale index dir"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repo_cache_divergent_merge_rebinds_operation_to_bounded_op_store() {
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone()),
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: Some(dir.path().to_path_buf()),
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let project = unique("proj-div-rebind");
    let repo = unique("repo-div-rebind");
    store.register_project(&project, None).await.unwrap();

    svc.open_workspace(Request::new(OpenWorkspaceRequest {
        project_id: project.clone(),
        repo_id: repo.clone(),
        name: "default".into(),
        base_commit_id: String::new(),
    }))
    .await
    .unwrap();

    let ctx = svc
        .read_context(None, &repo, "divergent merge rebind check")
        .await
        .unwrap();

    super::engine::run_jj_blocking(move || async move {
        let base = ctx.load_single_head_readonly().await?;
        let root_id = base.store().root_commit_id().clone();
        let empty_tree =
            MergedTree::resolved(base.store().clone(), base.store().empty_tree_id().clone());

        let mut tx1 = base.start_transaction();
        tx1.repo_mut()
            .new_commit(vec![root_id.clone()], empty_tree.clone())
            .set_description("divergent side 1")
            .write()
            .await
            .unwrap();
        let _repo1 = tx1.commit("side 1").await.unwrap();

        let mut tx2 = base.start_transaction();
        tx2.repo_mut()
            .new_commit(vec![root_id], empty_tree)
            .set_description("divergent side 2")
            .write()
            .await
            .unwrap();
        let repo2 = tx2.write("side 2").await.unwrap().leave_unpublished();
        ctx.store
            .update_op_heads_for_project(
                &ctx.repo_id,
                &ctx.project_id,
                &[],
                repo2.op_id().as_bytes(),
            )
            .await
            .unwrap();

        assert_eq!(
            ctx.store
                .get_op_heads_for_project(&ctx.repo_id, &ctx.project_id)
                .await
                .unwrap()
                .len(),
            2,
            "precondition: repository must have 2 divergent operation heads"
        );

        let merged = ctx.load_at_single_head().await?;
        assert_eq!(
            ctx.store
                .get_op_heads_for_project(&ctx.repo_id, &ctx.project_id)
                .await
                .unwrap()
                .len(),
            1,
            "load_at_single_head must merge divergent heads down to 1"
        );
        assert!(
            Arc::ptr_eq(&merged.operation().op_store(), merged.op_store()),
            "merged repo operation must be rebound to pinned_loader's bounded op_store"
        );

        let hits_before = ctx.repo_cache.hits();
        let cached = ctx.load_single_head_readonly().await?;
        assert_eq!(
            ctx.repo_cache.hits(),
            hits_before + 1,
            "divergent merge must populate RepoCache for subsequent loads"
        );
        assert!(Arc::ptr_eq(&cached, &merged));
        assert!(
            Arc::ptr_eq(&cached.operation().op_store(), cached.op_store()),
            "cached repo operation must point to pinned_loader's bounded op_store"
        );
        Ok(())
    })
    .await
    .unwrap();
}

struct SilentReadGate {
    armed: std::sync::atomic::AtomicBool,
    released: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Notify,
    waker: std::sync::Mutex<Option<std::task::Waker>>,
}

impl SilentReadGate {
    fn new() -> Self {
        Self {
            armed: std::sync::atomic::AtomicBool::new(false),
            released: std::sync::atomic::AtomicBool::new(false),
            entered: tokio::sync::Notify::new(),
            waker: std::sync::Mutex::new(None),
        }
    }

    fn arm(&self) {
        self.waker.lock().unwrap().take();
        self.released
            .store(false, std::sync::atomic::Ordering::SeqCst);
        self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn release_silently(&self) {
        self.released
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn release_and_wake(&self) {
        self.released
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if let Some(waker) = self.waker.lock().unwrap().take() {
            waker.wake();
        }
    }

    async fn maybe_pause(&self) {
        use std::sync::atomic::Ordering;
        if !self.armed.swap(false, Ordering::SeqCst) {
            return;
        }
        let mut notified = false;
        std::future::poll_fn(|cx| {
            if self.released.load(Ordering::SeqCst) {
                return std::task::Poll::Ready(());
            }
            *self.waker.lock().unwrap() = Some(cx.waker().clone());
            if !notified {
                notified = true;
                self.entered.notify_one();
            }
            std::task::Poll::Pending
        })
        .await;
    }
}

struct GatedSqliteMeta {
    inner: SqliteMetadataStore,
    commit_gate: SilentReadGate,
    tree_gate: SilentReadGate,
}

#[tonic::async_trait]
impl MetadataStore for GatedSqliteMeta {
    fn backend_name(&self) -> &'static str {
        "gated-sqlite"
    }
    async fn register_project(
        &self,
        project_id: &str,
        name: Option<&str>,
    ) -> crate::store::StoreResult<()> {
        self.inner.register_project(project_id, name).await
    }
    async fn is_project_registered(&self, project_id: &str) -> crate::store::StoreResult<bool> {
        self.inner.is_project_registered(project_id).await
    }
    async fn get_repo_project_id(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<Option<String>> {
        self.inner.get_repo_project_id(repo_id).await
    }
    async fn get_repo_project_and_op_heads(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<(String, Vec<crate::store::OpId>)> {
        self.inner.get_repo_project_and_op_heads(repo_id).await
    }
    async fn register_repo_in_project(
        &self,
        repo_id: &str,
        project_id: &str,
        name: Option<&str>,
    ) -> crate::store::StoreResult<String> {
        self.inner
            .register_repo_in_project(repo_id, project_id, name)
            .await
    }
    async fn delete_repository(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
    ) -> crate::store::StoreResult<bool> {
        self.inner
            .delete_repository(repo_id, expected_project_id)
            .await
    }
    async fn get_commit(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::backend::Commit>> {
        self.commit_gate.maybe_pause().await;
        self.inner.get_commit(project_id, commit_id).await
    }
    async fn get_commit_generation(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> crate::store::StoreResult<Option<u64>> {
        self.inner
            .get_commit_generation(project_id, commit_id)
            .await
    }
    async fn put_commit(
        &self,
        project_id: &str,
        commit_id: &[u8],
        commit: &jj_server_common::backend::Commit,
        generation: u64,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_commit(project_id, commit_id, commit, generation)
            .await
    }
    async fn list_commit_ids(
        &self,
        project_id: &str,
        after_commit_id: Option<&[u8]>,
        limit: usize,
    ) -> crate::store::StoreResult<Vec<crate::store::CommitId>> {
        self.inner
            .list_commit_ids(project_id, after_commit_id, limit)
            .await
    }
    async fn current_commit_watermark(
        &self,
        project_id: &str,
    ) -> crate::store::StoreResult<Vec<u8>> {
        self.inner.current_commit_watermark(project_id).await
    }
    async fn list_commit_ids_since(
        &self,
        project_id: &str,
        since_token: &[u8],
        limit: usize,
    ) -> crate::store::StoreResult<(Vec<crate::store::CommitId>, Vec<u8>, bool)> {
        self.inner
            .list_commit_ids_since(project_id, since_token, limit)
            .await
    }
    async fn resolve_commit_id_prefix(
        &self,
        project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::CommitId>> {
        self.inner
            .resolve_commit_id_prefix(project_id, min_id, max_id)
            .await
    }
    async fn get_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
    ) -> crate::store::StoreResult<Option<Vec<jj_server_common::backend::TreeEntry>>> {
        self.tree_gate.maybe_pause().await;
        self.inner.get_tree(project_id, tree_id).await
    }
    async fn put_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
        entries: &[jj_server_common::backend::TreeEntry],
    ) -> crate::store::StoreResult<()> {
        self.inner.put_tree(project_id, tree_id, entries).await
    }
    async fn find_existing_trees(
        &self,
        project_id: &str,
        tree_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashSet<Vec<u8>>> {
        self.inner.find_existing_trees(project_id, tree_ids).await
    }
    async fn get_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
    ) -> crate::store::StoreResult<Option<String>> {
        self.inner.get_symlink(project_id, symlink_id).await
    }
    async fn put_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
        target: &str,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_symlink(project_id, symlink_id, target).await
    }
    async fn find_existing_symlinks(
        &self,
        project_id: &str,
        symlink_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashSet<Vec<u8>>> {
        self.inner
            .find_existing_symlinks(project_id, symlink_ids)
            .await
    }
    async fn get_blob_record(
        &self,
        project_id: &str,
        blob_id: &[u8],
    ) -> crate::store::StoreResult<Option<crate::store::BlobRecord>> {
        self.inner.get_blob_record(project_id, blob_id).await
    }
    async fn get_blob_sizes_batch(
        &self,
        project_id: &str,
        blob_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashMap<Vec<u8>, u64>> {
        self.inner.get_blob_sizes_batch(project_id, blob_ids).await
    }
    async fn get_global_blob_record(
        &self,
        blob_id: &[u8],
    ) -> crate::store::StoreResult<Option<crate::store::BlobRecord>> {
        self.inner.get_global_blob_record(blob_id).await
    }
    async fn put_blob_record(
        &self,
        project_id: &str,
        record: &crate::store::BlobRecord,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_blob_record(project_id, record).await
    }
    async fn add_blob_replica_location(
        &self,
        blob_id: &[u8],
        location: &str,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .add_blob_replica_location(blob_id, location)
            .await
    }
    async fn get_operation(
        &self,
        repo_id: &str,
        op_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::Operation>> {
        self.inner.get_operation(repo_id, op_id).await
    }
    async fn get_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::Operation>> {
        self.inner
            .get_operation_for_project(repo_id, expected_project_id, op_id)
            .await
    }
    async fn put_operation(
        &self,
        repo_id: &str,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_operation(repo_id, op_id, op).await
    }
    async fn put_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
        require_dependencies_exist: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_operation_for_project(
                repo_id,
                expected_project_id,
                op_id,
                op,
                require_dependencies_exist,
            )
            .await
    }
    async fn resolve_operation_id_prefix(
        &self,
        repo_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .resolve_operation_id_prefix(repo_id, min_id, max_id)
            .await
    }
    async fn resolve_operation_id_prefix_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .resolve_operation_id_prefix_for_project(repo_id, expected_project_id, min_id, max_id)
            .await
    }
    async fn get_view(
        &self,
        repo_id: &str,
        view_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::View>> {
        self.inner.get_view(repo_id, view_id).await
    }
    async fn get_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::View>> {
        self.inner
            .get_view_for_project(repo_id, expected_project_id, view_id)
            .await
    }
    async fn has_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> crate::store::StoreResult<bool> {
        self.inner
            .has_view_for_project(repo_id, expected_project_id, view_id)
            .await
    }
    async fn put_view(
        &self,
        repo_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_view(repo_id, view_id, view).await
    }
    async fn put_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_view_for_project(repo_id, expected_project_id, view_id, view)
            .await
    }
    async fn get_op_heads(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<Option<Vec<crate::store::OpId>>> {
        self.inner.get_op_heads(repo_id).await
    }
    async fn update_op_heads(
        &self,
        repo_id: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner.update_op_heads(repo_id, old_ids, new_id).await
    }
    async fn update_op_heads_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        old_head_ids: &[Vec<u8>],
        new_head_id: &[u8],
        require_op_exists: bool,
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .update_op_heads_for_project(
                repo_id,
                expected_project_id,
                old_head_ids,
                new_head_id,
                require_op_exists,
            )
            .await
    }
    async fn publish_operation_atomic(
        &self,
        repo_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
        old_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .publish_operation_atomic(repo_id, view_id, view, op_id, op, old_ids)
            .await
    }
    async fn publish_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
        old_op_head_ids: &[Vec<u8>],
        require_dependencies_exist: bool,
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .publish_operation_for_project(
                repo_id,
                expected_project_id,
                view_id,
                view,
                op_id,
                op,
                old_op_head_ids,
                require_dependencies_exist,
            )
            .await
    }
    async fn compare_and_swap_op_heads(
        &self,
        repo_id: &str,
        expected_old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> crate::store::StoreResult<()> {
        self.inner
            .compare_and_swap_op_heads(repo_id, expected_old_ids, new_id)
            .await
    }
    async fn update_op_heads_cas_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        expected_exact_heads: &[Vec<u8>],
        new_head_id: &[u8],
        require_op_exists: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .update_op_heads_cas_for_project(
                repo_id,
                expected_project_id,
                expected_exact_heads,
                new_head_id,
                require_op_exists,
            )
            .await
    }
    async fn get_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<Option<jj_server_common::workspace::WorkspaceState>> {
        self.inner.get_workspace(repo_id, workspace_name).await
    }
    async fn get_repo_project_and_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<
        Option<(String, Option<jj_server_common::workspace::WorkspaceState>)>,
    > {
        self.inner
            .get_repo_project_and_workspace(repo_id, workspace_name)
            .await
    }
    async fn put_workspace_cas(
        &self,
        workspace: &jj_server_common::workspace::WorkspaceState,
        expected_operation_id: Option<&[u8]>,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_workspace_cas(workspace, expected_operation_id)
            .await
    }
    async fn put_workspace_cas_for_project(
        &self,
        expected_project_id: &str,
        workspace: &jj_server_common::workspace::WorkspaceState,
        expected_operation_id: Option<&[u8]>,
        require_operation_exists: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_workspace_cas_for_project(
                expected_project_id,
                workspace,
                expected_operation_id,
                require_operation_exists,
            )
            .await
    }
    async fn list_workspaces(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<Vec<jj_server_common::workspace::WorkspaceState>> {
        self.inner.list_workspaces(repo_id).await
    }
    async fn list_workspaces_page_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> crate::store::StoreResult<(Vec<jj_server_common::workspace::WorkspaceState>, bool)> {
        self.inner
            .list_workspaces_page_for_project(
                repo_id,
                expected_project_id,
                after_workspace_name,
                limit,
                max_bytes,
            )
            .await
    }
    async fn delete_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<bool> {
        self.inner.delete_workspace(repo_id, workspace_name).await
    }
    async fn delete_workspace_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<bool> {
        self.inner
            .delete_workspace_for_project(repo_id, expected_project_id, workspace_name)
            .await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repo_cache_shared_store_reads_do_not_inherit_short_waiter_deadline() {
    use std::time::{Duration, Instant};

    use jj_lib::backend::{CopyId, TreeValue};
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::{RepoPath, RepoPathBuf};

    let dir = tempfile::tempdir().unwrap();
    let sqlite = SqliteMetadataStore::open(&dir.path().join("meta.db")).unwrap();
    let meta = Arc::new(GatedSqliteMeta {
        inner: sqlite,
        commit_gate: SilentReadGate::new(),
        tree_gate: SilentReadGate::new(),
    });
    let blobs = Arc::new(crate::store::MemoryBlobStore::new());
    let store = Arc::new(CompositeStore::new(meta.clone(), blobs));
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone()),
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: Some(dir.path().join("idx")),
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let project = unique("proj-cached-dl");
    let repo = unique("repo-cached-dl");
    store.register_project(&project, None).await.unwrap();

    svc.open_workspace(Request::new(OpenWorkspaceRequest {
        project_id: project.clone(),
        repo_id: repo.clone(),
        name: "default".into(),
        base_commit_id: String::new(),
    }))
    .await
    .unwrap();

    let ctx = svc
        .read_context(None, &repo, "cached store deadline isolation check")
        .await
        .unwrap();

    let (commit_id, tree_id) = {
        let base = ctx.load_at_single_head().await.unwrap();
        let mut tx = base.start_transaction();
        let jj_store = tx.repo().store().clone();
        let root_id = jj_store.root_commit_id().clone();
        let path = RepoPath::from_internal_string("hello.txt").unwrap();
        let file_id = jj_store
            .write_file(path, &mut &b"hello world\n"[..])
            .await
            .unwrap();
        let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
            jj_store.clone(),
            jj_store.empty_tree_id().clone(),
        ));
        builder.set_or_remove(
            path.to_owned(),
            Some(TreeValue::File {
                id: file_id,
                executable: false,
                copy_id: CopyId::placeholder(),
            }),
        );
        let tree = builder.write_tree().await.unwrap();
        let tree_id = tree.tree_ids().as_resolved().unwrap().clone();
        let commit = tx
            .repo_mut()
            .new_commit(vec![root_id], tree)
            .set_description("seed commit with file")
            .write()
            .await
            .unwrap();
        let cid = commit.id().clone();
        tx.commit("seed commit").await.unwrap();
        (cid, tree_id)
    };

    let repo_a = ctx.load_single_head_readonly().await.unwrap();
    let repo_b = ctx.load_single_head_readonly().await.unwrap();
    assert!(Arc::ptr_eq(&repo_a, &repo_b));
    assert!(ctx.repo_cache.hits() >= 1);
    assert_ne!(tree_id, *repo_a.store().empty_tree_id());

    let long_deadline = Instant::now() + Duration::from_secs(30);
    let expired_deadline = Instant::now()
        .checked_sub(Duration::from_secs(1))
        .unwrap_or_else(Instant::now);

    // 1) Deterministic handoff for read_commit: starter with long deadline parks in
    //    GatedSqliteMeta::get_commit, then an expired-deadline waiter joins CachedLoader and
    //    polls the shared future into SqliteMetadataStore::get_commit.
    repo_a.store().clear_caches();
    meta.commit_gate.arm();
    let mut commit_long = Box::pin(crate::resilience::with_rpc_deadline(
        Some(long_deadline),
        repo_a.store().get_commit_async(&commit_id),
    ));
    {
        let entered = meta.commit_gate.entered.notified();
        tokio::pin!(entered);
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut commit_long => panic!("expected commit read to pause at gate, got {res:?}"),
        }
    }
    meta.commit_gate.release_silently();
    let waiter_commit = crate::resilience::with_rpc_deadline(
        Some(expired_deadline),
        repo_b.store().get_commit_async(&commit_id),
    )
    .await;
    let starter_commit = commit_long
        .await
        .expect("long-deadline starter must not fail with DEADLINE_EXCEEDED from waiter poll");
    assert_eq!(starter_commit.id(), &commit_id);
    assert_eq!(
        waiter_commit
            .expect("detached cached commit read must not fail under expired waiter deadline")
            .id(),
        &commit_id
    );

    // 2) Deterministic handoff for read_tree: same check for tree_cache CachedLoader.
    repo_a.store().clear_caches();
    meta.tree_gate.arm();
    let mut tree_long = Box::pin(crate::resilience::with_rpc_deadline(
        Some(long_deadline),
        repo_a.store().get_tree(RepoPathBuf::root(), &tree_id),
    ));
    {
        let entered = meta.tree_gate.entered.notified();
        tokio::pin!(entered);
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut tree_long => panic!("expected tree read to pause at gate, got {res:?}"),
        }
    }
    meta.tree_gate.release_silently();
    let waiter_tree = crate::resilience::with_rpc_deadline(
        Some(expired_deadline),
        repo_b.store().get_tree(RepoPathBuf::root(), &tree_id),
    )
    .await;
    let starter_tree = tree_long
        .await
        .expect("long-deadline tree starter must not fail with DEADLINE_EXCEEDED from waiter poll");
    assert_eq!(starter_tree.id(), &tree_id);
    assert_eq!(
        waiter_tree
            .expect("detached cached tree read must not fail under expired waiter deadline")
            .id(),
        &tree_id
    );

    // 3) Concurrent run_jj_blocking callers: a short-deadline waiter still times out cleanly
    //    via run_jj_blocking's own deadline guard while the long-deadline caller succeeds once
    //    storage finishes.
    for test_tree in [false, true] {
        repo_a.store().clear_caches();
        let gate = if test_tree {
            &meta.tree_gate
        } else {
            &meta.commit_gate
        };
        gate.arm();

        let ctx_long = ctx.clone();
        let commit_id_long = commit_id.clone();
        let tree_id_long = tree_id.clone();
        let long_task = tokio::spawn(crate::resilience::with_rpc_deadline(
            Some(Instant::now() + Duration::from_secs(30)),
            super::engine::run_jj_blocking(move || async move {
                let r = ctx_long.load_single_head_readonly().await?;
                if test_tree {
                    let t = r
                        .store()
                        .get_tree(RepoPathBuf::root(), &tree_id_long)
                        .await
                        .map_err(|e| super::engine::backend_status("read tree", e))?;
                    assert_eq!(t.id(), &tree_id_long);
                } else {
                    let c = r
                        .store()
                        .get_commit_async(&commit_id_long)
                        .await
                        .map_err(|e| super::engine::backend_status("read commit", e))?;
                    assert_eq!(c.id(), &commit_id_long);
                }
                Ok(())
            }),
        ));

        gate.entered.notified().await;

        let ctx_short = ctx.clone();
        let commit_id_short = commit_id.clone();
        let tree_id_short = tree_id.clone();
        let short_err = crate::resilience::with_rpc_deadline(
            Some(Instant::now() + Duration::from_millis(40)),
            super::engine::run_jj_blocking(move || async move {
                let r = ctx_short.load_single_head_readonly().await?;
                if test_tree {
                    r.store()
                        .get_tree(RepoPathBuf::root(), &tree_id_short)
                        .await
                        .map_err(|e| super::engine::backend_status("read tree", e))?;
                } else {
                    r.store()
                        .get_commit_async(&commit_id_short)
                        .await
                        .map_err(|e| super::engine::backend_status("read commit", e))?;
                }
                Ok(())
            }),
        )
        .await
        .expect_err("short-deadline waiter must still time out via run_jj_blocking");
        assert_eq!(short_err.code(), tonic::Code::DeadlineExceeded);

        gate.release_and_wake();
        long_task
            .await
            .unwrap()
            .expect("long-deadline caller must succeed after short-deadline waiter expires");
    }

    // 4) Uncached RepoCache (repo_cache_entries == 0) keeps direct RPC_DEADLINE propagation.
    let uncached_svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone()),
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: Some(dir.path().join("idx-uncached")),
            repo_cache_entries: 0,
            ..WorkspacesConfig::default()
        },
    );
    let uncached_ctx = uncached_svc
        .read_context(None, &repo, "uncached deadline propagation check")
        .await
        .unwrap();
    let uncached_repo = uncached_ctx.load_single_head_readonly().await.unwrap();
    uncached_repo.store().clear_caches();
    let uncached_err = crate::resilience::with_rpc_deadline(
        Some(expired_deadline),
        uncached_repo.store().get_commit_async(&commit_id),
    )
    .await
    .expect_err("uncached store must still propagate RPC_DEADLINE into storage");
    assert_eq!(
        super::engine::backend_status("uncached read commit", uncached_err).code(),
        tonic::Code::DeadlineExceeded
    );
}

#[tokio::test]
async fn inline_changes_commit_query_and_preuploaded_file_id() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj");
    let repo = unique("repo");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    // Pre-upload a > 1 MiB blob directly into project storage (simulating BackendService.WriteFileStream).
    let large_payload = vec![b'x'; super::MAX_INLINE_FILE_BYTES + 128];
    let large_blob_id = crate::hash_utils::try_compute_git_blob_hash(&large_payload).unwrap();
    h.store
        .put_file(
            &project,
            &large_blob_id,
            bytes::Bytes::from(large_payload.clone()),
        )
        .await
        .unwrap();

    // Commit small inline file, executable, symlink, and pre-uploaded large file in one RPC.
    let c1 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "inline commit".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                file("README.md", "hello inline\n", 0),
                ChangeEntry {
                    path: "bin/run.sh".into(),
                    kind: ChangeKind::Executable as i32,
                    content: b"#!/bin/sh\necho ok\n".to_vec(),
                    executable: true,
                    ..Default::default()
                },
                ChangeEntry {
                    path: "latest".into(),
                    kind: ChangeKind::Symlink as i32,
                    symlink_target: "README.md".into(),
                    ..Default::default()
                },
                ChangeEntry {
                    path: "assets/large.bin".into(),
                    kind: ChangeKind::File as i32,
                    file_id: large_blob_id.clone(),
                    ..Default::default()
                },
            ],
        }))
        .await;
    assert_eq!(c1.created_commit_id.len(), 40);
    assert!(c1.working_copy_changes.is_empty());

    // Inline Query snapshots a modification and deletion into `@` and returns the diff.
    let q = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "diff".into(),
            args: vec!["--name-only".into()],
            max_bytes: 0,
            inline_changes: vec![
                file("README.md", "updated via query\n", 0),
                ChangeEntry {
                    path: "latest".into(),
                    kind: ChangeKind::Delete as i32,
                    ..Default::default()
                },
            ],
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(q.exit_code, 0);
    assert!(q.output.contains("README.md"), "diff was: {}", q.output);
    assert!(q.output.contains("latest"), "diff was: {}", q.output);

    // Checkout of c1 returns all four committed entries with exact bytes.
    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project,
            repo_id: repo,
            from_tree_id: String::new(),
            to_commit_id: c1.created_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(co.changes.len(), 4);
    let large_entry = co
        .changes
        .iter()
        .find(|e| e.path == "assets/large.bin")
        .expect("large.bin should be checked out");
    assert_eq!(large_entry.content.len(), large_payload.len());
}

#[tokio::test]
async fn inline_changes_validation_and_limits() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj");
    let repo = unique("repo");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    // Oversized inline file (> 1 MiB) fails with RESOURCE_EXHAUSTED.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![ChangeEntry {
                path: "big.bin".into(),
                kind: ChangeKind::File as i32,
                content: vec![0u8; super::MAX_INLINE_FILE_BYTES + 1],
                ..Default::default()
            }],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);

    // Missing pre-uploaded file_id fails with FAILED_PRECONDITION.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![ChangeEntry {
                path: "missing.bin".into(),
                kind: ChangeKind::File as i32,
                file_id: vec![0xab; jj_server_common::FILE_ID_LENGTH],
                ..Default::default()
            }],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    // Duplicate paths fail with INVALID_ARGUMENT.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file("dup.txt", "a", 0), file("dup.txt", "b", 0)],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // Mixing content and file_id fails with INVALID_ARGUMENT.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![ChangeEntry {
                path: "both.txt".into(),
                kind: ChangeKind::File as i32,
                content: b"abc".to_vec(),
                file_id: vec![0x11; jj_server_common::FILE_ID_LENGTH],
                ..Default::default()
            }],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // Mixing min_seq > 0 with inline_changes fails with INVALID_ARGUMENT.
    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 1,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![file("a.txt", "x", 0)],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // Inline Query on an unopened workspace returns NOT_FOUND rather than creating `@`.
    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: format!("{repo}/never-opened"),
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![file("a.txt", "x", 0)],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    // Empty symlink_target fails with INVALID_ARGUMENT.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![ChangeEntry {
                path: "empty_link".into(),
                kind: ChangeKind::Symlink as i32,
                symlink_target: String::new(),
                ..Default::default()
            }],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // Oversized symlink_target (> MAX_REPO_PATH_BYTES) fails with INVALID_ARGUMENT,
    // while exactly MAX_REPO_PATH_BYTES is accepted.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![ChangeEntry {
                path: "too_long_link".into(),
                kind: ChangeKind::Symlink as i32,
                symlink_target: "t".repeat(jj_server_common::MAX_REPO_PATH_BYTES + 1),
                ..Default::default()
            }],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let max_target = "t".repeat(jj_server_common::MAX_REPO_PATH_BYTES);
    let snap = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![
                ChangeEntry {
                    path: "max_link".into(),
                    kind: ChangeKind::Symlink as i32,
                    symlink_target: max_target.clone(),
                    ..Default::default()
                },
                // Executable OR-precedence: File+executable=true and Executable+executable=false
                // both persist as executable.
                ChangeEntry {
                    path: "exec_by_flag.sh".into(),
                    kind: ChangeKind::File as i32,
                    content: b"#!/bin/sh\n".to_vec(),
                    executable: true,
                    ..Default::default()
                },
                ChangeEntry {
                    path: "exec_by_kind.sh".into(),
                    kind: ChangeKind::Executable as i32,
                    content: b"#!/bin/sh\n".to_vec(),
                    executable: false,
                    ..Default::default()
                },
            ],
        }))
        .await;
    let wc_co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project,
            repo_id: repo,
            from_tree_id: String::new(),
            to_commit_id: snap.wc_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    let max_link = wc_co
        .changes
        .iter()
        .find(|c| c.path == "max_link")
        .expect("missing max_link");
    assert_eq!(max_link.kind, ChangeKind::Symlink as i32);
    assert_eq!(max_link.symlink_target, max_target);
    for path in ["exec_by_flag.sh", "exec_by_kind.sh"] {
        let entry = wc_co
            .changes
            .iter()
            .find(|c| c.path == path)
            .unwrap_or_else(|| panic!("missing {path}"));
        assert!(entry.executable, "{path} should be executable");
        assert_eq!(entry.kind, ChangeKind::Executable as i32);
    }
    let _ = ws;
}

#[tokio::test]
async fn inline_changes_rejects_oversized_paths_and_cross_project_file_id() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project_a = unique("proj-a");
    let project_b = unique("proj-b");
    let repo_a = unique("repo-a");
    let ws_a = h.open(&project_a, &repo_a, "").await.workspace_id;
    h.store.register_project(&project_b, None).await.unwrap();

    // Path exceeding MAX_REPO_PATH_BYTES (4,096) across valid-length segments fails with
    // INVALID_ARGUMENT on both RunActions and Query.
    let deep_oversized = vec!["a".repeat(20); 200].join("/");
    assert!(deep_oversized.len() > jj_server_common::MAX_REPO_PATH_BYTES);
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file(&deep_oversized, "x", 0)],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![file(&deep_oversized, "x", 0)],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // Single component exceeding Spanner's 1,024-byte ceiling fails with INVALID_ARGUMENT,
    // while a multi-component path totaling exactly MAX_REPO_PATH_BYTES is accepted.
    let long_component = "x".repeat(1_025);
    assert!(long_component.len() < jj_server_common::MAX_REPO_PATH_BYTES);
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file(&long_component, "x", 0)],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let max_valid_path = format!(
        "{}/{}/{}/{}",
        "a".repeat(1_023),
        "b".repeat(1_023),
        "c".repeat(1_023),
        "d".repeat(1_024)
    );
    assert_eq!(max_valid_path.len(), jj_server_common::MAX_REPO_PATH_BYTES);
    assert!(super::revset_eval::parse_safe_repo_path(&max_valid_path).is_ok());

    // Pre-uploaded file_id belonging to project_b cannot be referenced from project_a.
    let secret_payload = b"secret blob in project_b";
    let secret_id = crate::hash_utils::try_compute_git_blob_hash(secret_payload).unwrap();
    h.store
        .put_file(
            &project_b,
            &secret_id,
            bytes::Bytes::from_static(secret_payload),
        )
        .await
        .unwrap();
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_a,
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![ChangeEntry {
                path: "stolen.txt".into(),
                kind: ChangeKind::File as i32,
                file_id: secret_id,
                ..Default::default()
            }],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_query_rejects_worker_for_actor_quarantine_and_unsupported_command() {
    let store = Arc::new(CompositeStore::in_memory());
    let h = harness(store.clone());
    let project = unique("proj-iq");
    let repo = unique("repo-iq");
    let ws = h.open(&project, &repo, "").await.workspace_id;
    let initial_heads = store.get_op_heads(&repo).await.unwrap();

    // worker-for-actor cannot mutate via inline_changes on Query.
    let worker_id = CallerIdentity {
        subject: "worker/ns/bot".into(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: true,
        kind: CallerKind::OidcActor,
    };
    let mut worker_req = Request::new(QueryRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![file("denied.txt", "nope\n", 0)],
    });
    worker_req.extensions_mut().insert(worker_id);
    let err = h.svc.query(worker_req).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert_eq!(store.get_op_heads(&repo).await.unwrap(), initial_heads);

    // CommitScoped callers cannot call Query with inline_changes either.
    let commit_scoped_id = CallerIdentity {
        subject: "commit-reader".into(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::CommitScoped,
    };
    let mut commit_scoped_req = Request::new(QueryRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![file("commit-scoped.txt", "nope\n", 0)],
    });
    commit_scoped_req.extensions_mut().insert(commit_scoped_id);
    let err = h.svc.query(commit_scoped_req).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert_eq!(store.get_op_heads(&repo).await.unwrap(), initial_heads);

    // Mismatched-suffix OidcActor cannot mutate via inline_changes on Query when
    // actor repo-suffix enforcement is enabled, while read-only Query still succeeds.
    let suffix_dir = tempfile::tempdir().unwrap();
    let suffix_svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone()).with_actor_repo_suffix_enforcement(true),
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: Some(suffix_dir.path().to_path_buf()),
            ..WorkspacesConfig::default()
        },
    );
    let mismatched_actor = CallerIdentity {
        subject: "oidc-actor/ns/alice".into(),
        actor_uid: Some("uid-alice".into()),
        actor_name: Some("alice".into()),
        atespace: Some("ns".into()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };
    let mut suffix_ro_req = Request::new(QueryRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![],
    });
    suffix_ro_req
        .extensions_mut()
        .insert(mismatched_actor.clone());
    assert_eq!(
        suffix_svc
            .query(suffix_ro_req)
            .await
            .unwrap()
            .into_inner()
            .exit_code,
        0
    );

    let mut suffix_mut_req = Request::new(QueryRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![file("wrong-suffix.txt", "nope\n", 0)],
    });
    suffix_mut_req.extensions_mut().insert(mismatched_actor);
    let err = suffix_svc.query(suffix_mut_req).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert_eq!(store.get_op_heads(&repo).await.unwrap(), initial_heads);

    // Unsupported Query commands must reject before publishing any inline snapshot.
    for (cmd, args) in [("push", vec![]), ("op", vec!["restore".to_string()])] {
        let err = h
            .svc
            .query(Request::new(QueryRequest {
                workspace_id: ws.clone(),
                min_seq: 0,
                command: cmd.into(),
                args,
                max_bytes: 0,
                inline_changes: vec![file("uncommitted.txt", "should not snapshot\n", 0)],
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        assert_eq!(store.get_op_heads(&repo).await.unwrap(), initial_heads);
    }
    let status = h.query(&ws, 0, "status", &[]).await;
    assert!(
        status.contains("The working copy has no changes."),
        "unexpected status after rejected Query: {status}"
    );

    // Quarantined repo allows read-only Query (empty inline_changes) but rejects mutating
    // inline Query with FAILED_PRECONDITION.
    let quar_dir = tempfile::tempdir().unwrap();
    let ks = crate::reconcile_op_heads::ReconcileKillSwitch::try_from_repo_lists(
        Vec::<&str>::new(),
        [repo.as_str()],
    )
    .unwrap();
    let quar_svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone()),
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: Some(quar_dir.path().to_path_buf()),
            kill_switch: ks,
            ..WorkspacesConfig::default()
        },
    );
    let ro_resp = quar_svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![],
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ro_resp.exit_code, 0);

    let quar_err = quar_svc
        .query(Request::new(QueryRequest {
            workspace_id: ws,
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![file("blocked.txt", "quarantined\n", 0)],
        }))
        .await
        .unwrap_err();
    assert_eq!(quar_err.code(), Code::FailedPrecondition);
    assert_eq!(store.get_op_heads(&repo).await.unwrap(), initial_heads);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_changes_directory_file_replacement_and_file_dir_conflict_preservation() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-df");
    let repo = unique("repo-df");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    // 1. Directory `a/{b,c}` replaced by file `a`.
    h.run_req(Request::new(RunActionsRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        actions: vec![act(action::Action::Commit(CommitAction {
            message: "dir a".into(),
            paths: vec![],
        }))],
        inline_changes: vec![file("a/b", "b\n", 0), file("a/c", "c\n", 0)],
    }))
    .await;

    let dir_to_file = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "file a".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("a", "now a file\n", 0)],
        }))
        .await;
    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            from_tree_id: String::new(),
            to_commit_id: dir_to_file.created_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(co.changes.len(), 1);
    assert_eq!(co.changes[0].path, "a");
    assert_eq!(co.changes[0].content, b"now a file\n");

    // 2. File `a` replaced by directory `a/b`.
    let file_to_dir = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "dir a/b".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("a/b", "back to dir\n", 0)],
        }))
        .await;
    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            from_tree_id: String::new(),
            to_commit_id: file_to_dir.created_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(co.changes.len(), 1);
    assert_eq!(co.changes[0].path, "a/b");
    assert_eq!(co.changes[0].content, b"back to dir\n");

    // 3. Same-batch transitions: Delete("a") + File("a/new"), File("d") + File("d/x"),
    //    File("e/x") + File("e").
    let same_batch = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "same batch".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                ChangeEntry {
                    path: "a".into(),
                    kind: ChangeKind::Delete as i32,
                    ..Default::default()
                },
                file("a/new", "fresh\n", 0),
                file("d", "discarded\n", 0),
                file("d/x", "wins over d\n", 0),
                file("e/x", "discarded\n", 0),
                file("e", "wins over e/x\n", 0),
            ],
        }))
        .await;
    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            from_tree_id: String::new(),
            to_commit_id: same_batch.created_commit_id.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    let paths: Vec<&str> = co.changes.iter().map(|c| c.path.as_str()).collect();
    assert_eq!(paths, vec!["a/new", "d/x", "e"]);

    // 4. Base-tree file/dir conflict preservation: side 1 has file `node`, side 2 has dir
    //    `node/{keep,edit}`. Writing `node/edit` inline must not wipe sibling `node/keep`.
    let base = same_batch.created_commit_id;
    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![base.clone()],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let side_file = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "side file".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("node", "file side\n", 0)],
        }))
        .await
        .created_commit_id;

    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![base],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let side_dir = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "side dir".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                file("node/keep", "preserve me\n", 0),
                file("node/edit", "v1\n", 0),
            ],
        }))
        .await
        .created_commit_id;

    h.run(
        &ws,
        0,
        vec![act(action::Action::Merge(MergeAction {
            parent_revisions: vec![side_file, side_dir],
            message: "file/dir conflict".into(),
            bookmark_name: String::new(),
        }))],
    )
    .await;

    let snap = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws,
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file("node/edit", "v2\n", 0)],
        }))
        .await;
    // Algebraic merge of ({edit: v2} - {edit: v2} + {keep, edit: v2}) preserves sibling
    // `node/keep` under the directory side instead of wiping it.
    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project,
            repo_id: repo,
            from_tree_id: String::new(),
            to_commit_id: snap.wc_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    let keep =
        co.changes.iter().find(|c| c.path == "node/keep").expect(
            "sibling node/keep under directory side of file/dir conflict must be preserved",
        );
    assert_eq!(keep.content, b"preserve me\n");
    let edit = co
        .changes
        .iter()
        .find(|c| c.path == "node/edit")
        .expect("node/edit must be present");
    assert_eq!(edit.content, b"v2\n");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_changes_conflicted_file_preserves_per_side_executable_bits_and_ancestor_delete() {
    use jj_server_common::backend::tree_value;

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-conf");
    let repo = unique("repo-conf");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    let base_script = "hunk1: base\nc1\nc2\nc3\nc4\nc5\nhunk2: base\n";
    let side1_script = "hunk1: side1\nc1\nc2\nc3\nc4\nc5\nhunk2: side1\n";
    let side2_script = "hunk1: side2\nc1\nc2\nc3\nc4\nc5\nhunk2: side2\n";

    let base = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "base".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                file("script.sh", base_script, 0),
                file("dir/conflict.txt", "base\n", 0),
            ],
        }))
        .await
        .created_commit_id;

    // Side 1: script.sh is executable; dir/conflict.txt modified.
    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![base.clone()],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let side1 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "side1".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                ChangeEntry {
                    path: "script.sh".into(),
                    kind: ChangeKind::Executable as i32,
                    content: side1_script.as_bytes().to_vec(),
                    executable: true,
                    ..Default::default()
                },
                file("dir/conflict.txt", "side1\n", 0),
            ],
        }))
        .await
        .created_commit_id;

    // Side 2: script.sh is non-executable; dir/conflict.txt modified differently.
    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![base],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let side2 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "side2".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                file("script.sh", side2_script, 0),
                file("dir/conflict.txt", "side2\n", 0),
            ],
        }))
        .await
        .created_commit_id;

    let merged = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![side1, side2],
                message: "merge".into(),
                bookmark_name: String::new(),
            }))],
        )
        .await;
    assert!(merged.conflicted_paths.contains(&"script.sh".to_string()));
    assert!(
        merged
            .conflicted_paths
            .contains(&"dir/conflict.txt".to_string())
    );

    // Fetch materialized conflict markers for both conflicted files.
    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo,
            from_tree_id: String::new(),
            to_commit_id: merged.wc_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    let script_mat = String::from_utf8(
        co.changes
            .iter()
            .find(|c| c.path == "script.sh")
            .unwrap()
            .content
            .clone(),
    )
    .unwrap();
    let dir_conflict_mat = co
        .changes
        .iter()
        .find(|c| c.path == "dir/conflict.txt")
        .unwrap()
        .content
        .clone();

    // Replace only the first conflict block (hunk 1), leaving hunk 2 conflicted.
    let first_start = script_mat.find("<<<<<<<").expect("first conflict start");
    let first_end_marker = script_mat[first_start..]
        .find(">>>>>>>")
        .expect("first conflict end")
        + first_start;
    let first_end_nl = script_mat[first_end_marker..]
        .find('\n')
        .expect("first conflict end newline")
        + first_end_marker
        + 1;
    let partial_script = format!(
        "{}hunk1: resolved\n{}",
        &script_mat[..first_start],
        &script_mat[first_end_nl..]
    );
    assert!(
        partial_script.contains("<<<<<<<"),
        "hunk 2 markers must remain"
    );

    // Snapshot partial resolution of script.sh (as non-executable) and delete+recreate `dir`
    // with the raw marker bytes of dir/conflict.txt.
    let partial_snap = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![
                file("script.sh", &partial_script, 0),
                ChangeEntry {
                    path: "dir".into(),
                    kind: ChangeKind::Delete as i32,
                    ..Default::default()
                },
                ChangeEntry {
                    path: "dir/conflict.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: dir_conflict_mat,
                    ..Default::default()
                },
            ],
        }))
        .await;
    assert!(
        partial_snap
            .conflicted_paths
            .contains(&"script.sh".to_string()),
        "script.sh must remain conflicted"
    );
    assert!(
        !partial_snap
            .conflicted_paths
            .contains(&"dir/conflict.txt".to_string()),
        "dir/conflict.txt under deleted ancestor dir must skip marker merging and resolve"
    );

    // Verify per-side executable bits on unresolved script.sh are preserved:
    // side1 = true, base = false, side2 = false.
    let wc_commit = h
        .store
        .get_commit(&project, &hex::decode(&partial_snap.wc_commit_id).unwrap())
        .await
        .unwrap();
    assert_eq!(wc_commit.root_tree_id.len(), 3);
    let mut exec_bits = Vec::new();
    for root_tid in &wc_commit.root_tree_id {
        let entries = h.store.get_tree(&project, root_tid).await.unwrap();
        let entry = entries
            .iter()
            .find(|e| e.name == "script.sh")
            .expect("script.sh in side tree");
        match entry.value.as_ref().and_then(|v| v.value.as_ref()) {
            Some(tree_value::Value::File(f)) => {
                exec_bits.push(f.executable);
                let bytes = h
                    .store
                    .get_file_range(&project, &f.id, 0, None)
                    .await
                    .unwrap();
                let text = String::from_utf8(bytes.to_vec()).unwrap();
                assert!(
                    text.starts_with("hunk1: resolved\n"),
                    "resolved hunk1 should propagate to every side: {text:?}"
                );
            }
            other => panic!("expected File for script.sh, got {other:?}"),
        }
    }
    assert_eq!(exec_bits, vec![true, false, false]);

    // Fully resolving script.sh clears the conflict and applies the caller's executable bit.
    let resolved_snap = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws,
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![ChangeEntry {
                path: "script.sh".into(),
                kind: ChangeKind::Executable as i32,
                content: b"fully resolved\n".to_vec(),
                executable: true,
                ..Default::default()
            }],
        }))
        .await;
    assert!(
        resolved_snap.conflicted_paths.is_empty(),
        "resolved snapshot should have no conflicts: {:?}",
        resolved_snap.conflicted_paths
    );
    let final_commit = h
        .store
        .get_commit(&project, &hex::decode(&resolved_snap.wc_commit_id).unwrap())
        .await
        .unwrap();
    assert_eq!(final_commit.root_tree_id.len(), 1);
    let entries = h
        .store
        .get_tree(&project, &final_commit.root_tree_id[0])
        .await
        .unwrap();
    let entry = entries.iter().find(|e| e.name == "script.sh").unwrap();
    match entry.value.as_ref().and_then(|v| v.value.as_ref()) {
        Some(tree_value::Value::File(f)) => assert!(f.executable),
        other => panic!("expected resolved executable File, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_inline_run_actions_cas_retry_on_sqlite() {
    use std::collections::{HashMap, HashSet};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::future::BoxFuture;
    use jj_lib::ref_name::WorkspaceNameBuf;
    use jj_server_common::backend::{Commit, TreeEntry};
    use jj_server_common::op_store::{Operation, View};
    use jj_server_common::workspace::WorkspaceState;

    use crate::store::{BlobRecord, CommitId, OpId, StoreResult};

    type PreCasHook = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

    struct OneShotRaceMetadataStore {
        inner: Arc<SqliteMetadataStore>,
        cas_attempts: AtomicUsize,
        before_first_cas: Mutex<Option<PreCasHook>>,
    }

    #[tonic::async_trait]
    impl MetadataStore for OneShotRaceMetadataStore {
        fn backend_name(&self) -> &'static str {
            self.inner.backend_name()
        }
        async fn register_project(&self, project_id: &str, name: Option<&str>) -> StoreResult<()> {
            self.inner.register_project(project_id, name).await
        }
        async fn is_project_registered(&self, project_id: &str) -> StoreResult<bool> {
            self.inner.is_project_registered(project_id).await
        }
        async fn get_repo_project_id(&self, repo_id: &str) -> StoreResult<Option<String>> {
            self.inner.get_repo_project_id(repo_id).await
        }
        async fn get_repo_project_and_op_heads(
            &self,
            repo_id: &str,
        ) -> StoreResult<(String, Vec<OpId>)> {
            self.inner.get_repo_project_and_op_heads(repo_id).await
        }
        async fn register_repo_in_project(
            &self,
            repo_id: &str,
            project_id: &str,
            name: Option<&str>,
        ) -> StoreResult<String> {
            self.inner
                .register_repo_in_project(repo_id, project_id, name)
                .await
        }
        async fn delete_repository(
            &self,
            repo_id: &str,
            expected_project_id: Option<&str>,
        ) -> StoreResult<bool> {
            self.inner
                .delete_repository(repo_id, expected_project_id)
                .await
        }
        async fn get_commit(
            &self,
            project_id: &str,
            commit_id: &[u8],
        ) -> StoreResult<Option<Commit>> {
            self.inner.get_commit(project_id, commit_id).await
        }
        async fn get_commit_generation(
            &self,
            project_id: &str,
            commit_id: &[u8],
        ) -> StoreResult<Option<u64>> {
            self.inner
                .get_commit_generation(project_id, commit_id)
                .await
        }
        async fn put_commit(
            &self,
            project_id: &str,
            commit_id: &[u8],
            commit: &Commit,
            generation: u64,
        ) -> StoreResult<()> {
            self.inner
                .put_commit(project_id, commit_id, commit, generation)
                .await
        }
        async fn list_commit_ids(
            &self,
            project_id: &str,
            after_commit_id: Option<&[u8]>,
            limit: usize,
        ) -> StoreResult<Vec<CommitId>> {
            self.inner
                .list_commit_ids(project_id, after_commit_id, limit)
                .await
        }
        async fn current_commit_watermark(&self, project_id: &str) -> StoreResult<Vec<u8>> {
            self.inner.current_commit_watermark(project_id).await
        }
        async fn list_commit_ids_since(
            &self,
            project_id: &str,
            since_token: &[u8],
            limit: usize,
        ) -> StoreResult<(Vec<CommitId>, Vec<u8>, bool)> {
            self.inner
                .list_commit_ids_since(project_id, since_token, limit)
                .await
        }
        async fn resolve_commit_id_prefix(
            &self,
            project_id: &str,
            min_id: &[u8],
            max_id: &[u8],
        ) -> StoreResult<Vec<CommitId>> {
            self.inner
                .resolve_commit_id_prefix(project_id, min_id, max_id)
                .await
        }
        async fn get_tree(
            &self,
            project_id: &str,
            tree_id: &[u8],
        ) -> StoreResult<Option<Vec<TreeEntry>>> {
            self.inner.get_tree(project_id, tree_id).await
        }
        async fn put_tree(
            &self,
            project_id: &str,
            tree_id: &[u8],
            entries: &[TreeEntry],
        ) -> StoreResult<()> {
            self.inner.put_tree(project_id, tree_id, entries).await
        }
        async fn find_existing_trees(
            &self,
            project_id: &str,
            tree_ids: &[Vec<u8>],
        ) -> StoreResult<HashSet<Vec<u8>>> {
            self.inner.find_existing_trees(project_id, tree_ids).await
        }
        async fn get_symlink(
            &self,
            project_id: &str,
            symlink_id: &[u8],
        ) -> StoreResult<Option<String>> {
            self.inner.get_symlink(project_id, symlink_id).await
        }
        async fn put_symlink(
            &self,
            project_id: &str,
            symlink_id: &[u8],
            target: &str,
        ) -> StoreResult<()> {
            self.inner.put_symlink(project_id, symlink_id, target).await
        }
        async fn find_existing_symlinks(
            &self,
            project_id: &str,
            symlink_ids: &[Vec<u8>],
        ) -> StoreResult<HashSet<Vec<u8>>> {
            self.inner
                .find_existing_symlinks(project_id, symlink_ids)
                .await
        }
        async fn get_blob_record(
            &self,
            project_id: &str,
            blob_id: &[u8],
        ) -> StoreResult<Option<BlobRecord>> {
            self.inner.get_blob_record(project_id, blob_id).await
        }
        async fn get_blob_sizes_batch(
            &self,
            project_id: &str,
            blob_ids: &[Vec<u8>],
        ) -> StoreResult<HashMap<Vec<u8>, u64>> {
            self.inner.get_blob_sizes_batch(project_id, blob_ids).await
        }
        async fn get_global_blob_record(&self, blob_id: &[u8]) -> StoreResult<Option<BlobRecord>> {
            self.inner.get_global_blob_record(blob_id).await
        }
        async fn put_blob_record(&self, project_id: &str, record: &BlobRecord) -> StoreResult<()> {
            self.inner.put_blob_record(project_id, record).await
        }
        async fn add_blob_replica_location(
            &self,
            blob_id: &[u8],
            location: &str,
        ) -> StoreResult<()> {
            self.inner
                .add_blob_replica_location(blob_id, location)
                .await
        }
        async fn get_operation(
            &self,
            repo_id: &str,
            op_id: &[u8],
        ) -> StoreResult<Option<Operation>> {
            self.inner.get_operation(repo_id, op_id).await
        }
        async fn get_operation_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            op_id: &[u8],
        ) -> StoreResult<Option<Operation>> {
            self.inner
                .get_operation_for_project(repo_id, expected_project_id, op_id)
                .await
        }
        async fn put_operation(
            &self,
            repo_id: &str,
            op_id: &[u8],
            op: &Operation,
        ) -> StoreResult<()> {
            self.inner.put_operation(repo_id, op_id, op).await
        }
        async fn put_operation_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            op_id: &[u8],
            op: &Operation,
            require_dependencies_exist: bool,
        ) -> StoreResult<()> {
            self.inner
                .put_operation_for_project(
                    repo_id,
                    expected_project_id,
                    op_id,
                    op,
                    require_dependencies_exist,
                )
                .await
        }
        async fn resolve_operation_id_prefix(
            &self,
            repo_id: &str,
            min_id: &[u8],
            max_id: &[u8],
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .resolve_operation_id_prefix(repo_id, min_id, max_id)
                .await
        }
        async fn resolve_operation_id_prefix_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            min_id: &[u8],
            max_id: &[u8],
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .resolve_operation_id_prefix_for_project(
                    repo_id,
                    expected_project_id,
                    min_id,
                    max_id,
                )
                .await
        }
        async fn get_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<Option<View>> {
            self.inner.get_view(repo_id, view_id).await
        }
        async fn get_view_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
        ) -> StoreResult<Option<View>> {
            self.inner
                .get_view_for_project(repo_id, expected_project_id, view_id)
                .await
        }
        async fn has_view_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
        ) -> StoreResult<bool> {
            self.inner
                .has_view_for_project(repo_id, expected_project_id, view_id)
                .await
        }
        async fn put_view(&self, repo_id: &str, view_id: &[u8], view: &View) -> StoreResult<()> {
            self.inner.put_view(repo_id, view_id, view).await
        }
        async fn put_view_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
            view: &View,
        ) -> StoreResult<()> {
            self.inner
                .put_view_for_project(repo_id, expected_project_id, view_id, view)
                .await
        }
        async fn get_op_heads(&self, repo_id: &str) -> StoreResult<Option<Vec<OpId>>> {
            self.inner.get_op_heads(repo_id).await
        }
        async fn update_op_heads(
            &self,
            repo_id: &str,
            old_ids: &[Vec<u8>],
            new_id: &[u8],
        ) -> StoreResult<Vec<OpId>> {
            self.inner.update_op_heads(repo_id, old_ids, new_id).await
        }
        async fn update_op_heads_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            old_head_ids: &[Vec<u8>],
            new_head_id: &[u8],
            require_op_exists: bool,
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .update_op_heads_for_project(
                    repo_id,
                    expected_project_id,
                    old_head_ids,
                    new_head_id,
                    require_op_exists,
                )
                .await
        }
        async fn publish_operation_atomic(
            &self,
            repo_id: &str,
            view_id: &[u8],
            view: &View,
            op_id: &[u8],
            op: &Operation,
            old_ids: &[Vec<u8>],
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .publish_operation_atomic(repo_id, view_id, view, op_id, op, old_ids)
                .await
        }
        async fn publish_operation_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
            view: &View,
            op_id: &[u8],
            op: &Operation,
            old_op_head_ids: &[Vec<u8>],
            require_dependencies_exist: bool,
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .publish_operation_for_project(
                    repo_id,
                    expected_project_id,
                    view_id,
                    view,
                    op_id,
                    op,
                    old_op_head_ids,
                    require_dependencies_exist,
                )
                .await
        }
        async fn compare_and_swap_op_heads(
            &self,
            repo_id: &str,
            expected_old_ids: &[Vec<u8>],
            new_id: &[u8],
        ) -> StoreResult<()> {
            self.inner
                .compare_and_swap_op_heads(repo_id, expected_old_ids, new_id)
                .await
        }
        async fn update_op_heads_cas_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            expected_exact_heads: &[Vec<u8>],
            new_head_id: &[u8],
            require_op_exists: bool,
        ) -> StoreResult<()> {
            self.cas_attempts.fetch_add(1, Ordering::SeqCst);
            let hook = self.before_first_cas.lock().unwrap().take();
            if let Some(hook) = hook {
                hook().await;
            }
            self.inner
                .update_op_heads_cas_for_project(
                    repo_id,
                    expected_project_id,
                    expected_exact_heads,
                    new_head_id,
                    require_op_exists,
                )
                .await
        }
        async fn get_workspace(
            &self,
            repo_id: &str,
            workspace_name: &str,
        ) -> StoreResult<Option<WorkspaceState>> {
            self.inner.get_workspace(repo_id, workspace_name).await
        }
        async fn get_repo_project_and_workspace(
            &self,
            repo_id: &str,
            workspace_name: &str,
        ) -> StoreResult<Option<(String, Option<WorkspaceState>)>> {
            self.inner
                .get_repo_project_and_workspace(repo_id, workspace_name)
                .await
        }
        async fn put_workspace_cas(
            &self,
            workspace: &WorkspaceState,
            expected_operation_id: Option<&[u8]>,
        ) -> StoreResult<()> {
            self.inner
                .put_workspace_cas(workspace, expected_operation_id)
                .await
        }
        async fn put_workspace_cas_for_project(
            &self,
            expected_project_id: &str,
            workspace: &WorkspaceState,
            expected_operation_id: Option<&[u8]>,
            require_operation_exists: bool,
        ) -> StoreResult<()> {
            self.inner
                .put_workspace_cas_for_project(
                    expected_project_id,
                    workspace,
                    expected_operation_id,
                    require_operation_exists,
                )
                .await
        }
        async fn list_workspaces(&self, repo_id: &str) -> StoreResult<Vec<WorkspaceState>> {
            self.inner.list_workspaces(repo_id).await
        }
        async fn list_workspaces_page_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            after_workspace_name: Option<&str>,
            limit: usize,
            max_bytes: Option<usize>,
        ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
            self.inner
                .list_workspaces_page_for_project(
                    repo_id,
                    expected_project_id,
                    after_workspace_name,
                    limit,
                    max_bytes,
                )
                .await
        }
        async fn delete_workspace(&self, repo_id: &str, workspace_name: &str) -> StoreResult<bool> {
            self.inner.delete_workspace(repo_id, workspace_name).await
        }
        async fn delete_workspace_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            workspace_name: &str,
        ) -> StoreResult<bool> {
            self.inner
                .delete_workspace_for_project(repo_id, expected_project_id, workspace_name)
                .await
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cas-retry.db");
    let blobs: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
    let spy_meta = Arc::new(OneShotRaceMetadataStore {
        inner: Arc::new(SqliteMetadataStore::open(&db).unwrap()),
        cas_attempts: AtomicUsize::new(0),
        before_first_cas: Mutex::new(None),
    });
    let replica_a = harness(Arc::new(CompositeStore::new(
        spy_meta.clone(),
        blobs.clone(),
    )));

    let project = unique("proj-cas");
    let repo = unique("repo-cas");
    let ws_a = replica_a
        .svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            name: "ws-a".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    let ws_b = replica_a
        .svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            name: "ws-b".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;

    // Reset CAS counter after workspace opens, then arm a one-shot hook simulating a second
    // stateless replica advancing SQLite OpHeads right before replica A's first CAS publish.
    spy_meta.cas_attempts.store(0, Ordering::SeqCst);
    let replica_b_commit: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let replica_b_commit_slot = Arc::clone(&replica_b_commit);
    let db_b = db.clone();
    let blobs_b = blobs.clone();
    let project_b = project.clone();
    let repo_b = repo.clone();
    let ws_b_id = ws_b.clone();
    *spy_meta.before_first_cas.lock().unwrap() = Some(Box::new(move || {
        Box::pin(async move {
            let idx_dir = tempfile::tempdir().unwrap();
            let store_b = Arc::new(CompositeStore::new(
                Arc::new(SqliteMetadataStore::open(&db_b).unwrap()),
                blobs_b,
            ));
            let ctx_b = super::engine::RepoContext {
                store: store_b.clone(),
                project_id: project_b,
                repo_id: repo_b,
                identity: None,
                index_root: idx_dir.path().to_path_buf(),
                repo_cache: Arc::new(super::engine::RepoCache::new(0)),
                kill_switch: crate::reconcile_op_heads::ReconcileKillSwitch::new(),
                metrics: ServerMetrics::new(),
            };
            let prepared_b = super::validate_and_persist_inline_changes(
                &ctx_b.store,
                &ctx_b.project_id,
                vec![file("b.txt", "from replica b\n", 0)],
            )
            .await
            .unwrap();
            let req_b = RunActionsRequest {
                workspace_id: ws_b_id,
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: "commit from replica b".into(),
                    paths: vec![],
                }))],
                inline_changes: vec![],
            };
            let metrics_b = ServerMetrics::new();
            let res_b = super::engine::run_jj_blocking(move || async move {
                let ws_name = WorkspaceNameBuf::from("ws-b".to_string());
                super::run_actions_once(
                    &ctx_b,
                    &metrics_b,
                    &ws_name,
                    &req_b,
                    jj_server_common::MAX_GRPC_MESSAGE_BYTES,
                    &prepared_b,
                )
                .await
            })
            .await
            .unwrap()
            .expect("replica b intervening inline commit must win first CAS");
            *replica_b_commit_slot.lock().unwrap() = Some(res_b.response.created_commit_id);
        })
    }));

    let res_a = replica_a
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "commit from replica a".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("a.txt", "from replica a\n", 0)],
        }))
        .await;
    let commit_b = replica_b_commit
        .lock()
        .unwrap()
        .clone()
        .expect("replica b hook must have run");

    assert_eq!(
        spy_meta.cas_attempts.load(Ordering::SeqCst),
        2,
        "replica A must fail first SQLite CAS with CasConflict and succeed on retry"
    );
    assert_eq!(replica_a.store.get_op_heads(&repo).await.unwrap().len(), 1);

    let log = replica_a
        .query(&ws_a, 0, "log", &["--no-graph", "-r", "all()"])
        .await;
    assert!(log.contains("commit from replica a"), "{log}");
    assert!(log.contains("commit from replica b"), "{log}");

    let co_a = replica_a
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            from_tree_id: String::new(),
            to_commit_id: res_a.created_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(
        co_a.changes
            .iter()
            .any(|c| c.path == "a.txt" && c.content == b"from replica a\n")
    );

    let co_b = replica_a
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project,
            repo_id: repo,
            from_tree_id: String::new(),
            to_commit_id: commit_b,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(
        co_b.changes
            .iter()
            .any(|c| c.path == "b.txt" && c.content == b"from replica b\n")
    );
    let _ = ws_b;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_changes_conflicted_file_with_marker_like_content_preserves_long_markers() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-long-markers");
    let repo = unique("repo-long-markers");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    // Content lines containing 7-char `-------` and `=======` force jj_lib to materialize
    // conflicts with longer (11-char) markers.
    let base_doc =
        "-------\nhunk1: base\n=======\nc1\nc2\nc3\nc4\nc5\n-------\nhunk2: base\n=======\n";
    let side1_doc =
        "-------\nhunk1: side1\n=======\nc1\nc2\nc3\nc4\nc5\n-------\nhunk2: side1\n=======\n";
    let side2_doc =
        "-------\nhunk1: side2\n=======\nc1\nc2\nc3\nc4\nc5\n-------\nhunk2: side2\n=======\n";

    let base = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "base".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("notes.md", base_doc, 0)],
        }))
        .await
        .created_commit_id;

    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![base.clone()],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let side1 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "side1".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("notes.md", side1_doc, 0)],
        }))
        .await
        .created_commit_id;

    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![base],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let side2 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "side2".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("notes.md", side2_doc, 0)],
        }))
        .await
        .created_commit_id;

    let merged = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![side1, side2],
                message: "merge".into(),
                bookmark_name: String::new(),
            }))],
        )
        .await;
    assert!(merged.conflicted_paths.contains(&"notes.md".to_string()));

    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo,
            from_tree_id: String::new(),
            to_commit_id: merged.wc_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    let mat = String::from_utf8(
        co.changes
            .iter()
            .find(|c| c.path == "notes.md")
            .unwrap()
            .content
            .clone(),
    )
    .unwrap();
    assert!(
        mat.contains("<<<<<<<<<<<"),
        "expected 11-char conflict markers, got:\n{mat}"
    );

    // Snapshotting the unchanged materialized conflict must keep notes.md conflicted
    // rather than silently resolving it into a plain file with raw markers.
    let unchanged_snap = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file("notes.md", &mat, 0)],
        }))
        .await;
    assert!(
        unchanged_snap
            .conflicted_paths
            .contains(&"notes.md".to_string()),
        "unchanged long-marker conflict must remain conflicted"
    );

    // Partially resolving hunk 1 while leaving hunk 2's 11-char markers intact must
    // preserve the conflict and propagate hunk 1's resolution to every side.
    let first_start = mat.find("<<<<<<<<<<<").expect("hunk 1 start");
    let first_end = mat[first_start..].find(">>>>>>>>>>>").expect("hunk 1 end") + first_start;
    let first_end_nl = mat[first_end..].find('\n').expect("hunk 1 newline") + first_end + 1;
    let partial = format!(
        "{}hunk1: resolved\n{}",
        &mat[..first_start],
        &mat[first_end_nl..]
    );
    assert!(
        partial.contains("<<<<<<<<<<<"),
        "hunk 2 markers must remain"
    );

    let partial_snap = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws,
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file("notes.md", &partial, 0)],
        }))
        .await;
    assert!(
        partial_snap
            .conflicted_paths
            .contains(&"notes.md".to_string()),
        "partially resolved long-marker conflict must remain conflicted"
    );

    let wc_commit = h
        .store
        .get_commit(&project, &hex::decode(&partial_snap.wc_commit_id).unwrap())
        .await
        .unwrap();
    assert_eq!(wc_commit.root_tree_id.len(), 3);
    for root_tid in &wc_commit.root_tree_id {
        let entries = h.store.get_tree(&project, root_tid).await.unwrap();
        let entry = entries.iter().find(|e| e.name == "notes.md").unwrap();
        match entry.value.as_ref().and_then(|v| v.value.as_ref()) {
            Some(jj_server_common::backend::tree_value::Value::File(f)) => {
                let bytes = h
                    .store
                    .get_file_range(&project, &f.id, 0, None)
                    .await
                    .unwrap();
                let text = String::from_utf8(bytes.to_vec()).unwrap();
                assert!(
                    text.contains("hunk1: resolved\n"),
                    "hunk 1 resolution should propagate to every conflict side: {text:?}"
                );
            }
            other => panic!("expected File for notes.md, got {other:?}"),
        }
    }
}

struct InlineConflictCountingBlobStore {
    inner: Arc<MemoryBlobStore>,
    read_ids: std::sync::Mutex<Vec<Vec<u8>>>,
}

impl InlineConflictCountingBlobStore {
    fn new() -> Self {
        Self {
            inner: Arc::new(MemoryBlobStore::new()),
            read_ids: std::sync::Mutex::new(Vec::new()),
        }
    }
    fn take_read_ids(&self) -> Vec<Vec<u8>> {
        std::mem::take(&mut *self.read_ids.lock().unwrap())
    }
}

#[tonic::async_trait]
impl BlobStore for InlineConflictCountingBlobStore {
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_changes_conflict_scan_guards_oversized_sides_and_total_budget() {
    use bytes::Bytes;

    use crate::store::MemoryMetadataStore;

    let blobs = Arc::new(InlineConflictCountingBlobStore::new());
    let store = Arc::new(CompositeStore::new(
        Arc::new(MemoryMetadataStore::new()),
        blobs.clone(),
    ));
    let h = harness(store.clone());
    let project = unique("proj-cguard");
    let repo = unique("repo-cguard");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    // Part 1: Existing conflict side exceeding MAX_INLINE_FILE_BYTES falls back to plain()
    // without reading the oversized conflict-side blobs from BlobStore.
    let big_pad = "x".repeat(super::MAX_INLINE_FILE_BYTES + 128);
    let big_base = format!("{big_pad}\nbase\n").into_bytes();
    let big_s1 = format!("{big_pad}\nside1\n").into_bytes();
    let big_s2 = format!("{big_pad}\nside2\n").into_bytes();
    let big_base_id = crate::hash_utils::try_compute_git_blob_hash(&big_base).unwrap();
    let big_s1_id = crate::hash_utils::try_compute_git_blob_hash(&big_s1).unwrap();
    let big_s2_id = crate::hash_utils::try_compute_git_blob_hash(&big_s2).unwrap();
    for (id, data) in [
        (&big_base_id, big_base),
        (&big_s1_id, big_s1),
        (&big_s2_id, big_s2),
    ] {
        store
            .put_file(&project, id, Bytes::from(data))
            .await
            .unwrap();
    }

    let base_c = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "big base".into(),
                paths: vec![],
            }))],
            inline_changes: vec![ChangeEntry {
                path: "big.txt".into(),
                kind: ChangeKind::File as i32,
                file_id: big_base_id.clone(),
                ..Default::default()
            }],
        }))
        .await
        .created_commit_id;

    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![base_c.clone()],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let s1_c = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "big s1".into(),
                paths: vec![],
            }))],
            inline_changes: vec![ChangeEntry {
                path: "big.txt".into(),
                kind: ChangeKind::File as i32,
                file_id: big_s1_id.clone(),
                ..Default::default()
            }],
        }))
        .await
        .created_commit_id;

    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![base_c],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let s2_c = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "big s2".into(),
                paths: vec![],
            }))],
            inline_changes: vec![ChangeEntry {
                path: "big.txt".into(),
                kind: ChangeKind::File as i32,
                file_id: big_s2_id.clone(),
                ..Default::default()
            }],
        }))
        .await
        .created_commit_id;

    let big_merge = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![s1_c, s2_c],
                message: "big merge".into(),
                bookmark_name: String::new(),
            }))],
        )
        .await;
    assert!(big_merge.conflicted_paths.contains(&"big.txt".to_string()));

    let _ = blobs.take_read_ids();
    let marker_payload = "<<<<<<< conflict 1 of 1\n+++++++\nside1\n-------\nbase\n+++++++\nside2\n>>>>>>> conflict 1 of 1 ends\n";
    let big_snap = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file("big.txt", marker_payload, 0)],
        }))
        .await;
    let reads = blobs.take_read_ids();
    assert!(
        !big_snap.conflicted_paths.contains(&"big.txt".to_string()),
        "oversized conflict sides must fall back to plain file replacement"
    );
    assert!(
        !reads.contains(&big_base_id) && !reads.contains(&big_s1_id) && !reads.contains(&big_s2_id),
        "oversized conflict-side blobs must never be read from BlobStore"
    );

    // Part 2: Cumulative 16 MiB conflict-scan budget across multiple conflicted paths.
    // Each 2-way conflict (3 terms) charges 3 x ~600 KiB replicated incoming + 3 x ~600 KiB
    // sides (~3.52 MiB per path): 4 files (~14.1 MiB <= 16 MiB) stay conflicted; the 5th
    // (~17.6 MiB > 16 MiB) falls back to plain() without reading its conflict-side blobs.
    let pad_a = "a".repeat(600 * 1024);
    let pad_b = "b".repeat(600 * 1024);
    let a_base = format!("{pad_a}\nbase\n");
    let a_s1 = format!("{pad_a}\nside1\n");
    let a_s2 = format!("{pad_a}\nside2\n");
    let b_base = format!("{pad_b}\nbase\n");
    let b_s1 = format!("{pad_b}\nside1\n");
    let b_s2 = format!("{pad_b}\nside2\n");
    let b_base_id = crate::hash_utils::try_compute_git_blob_hash(b_base.as_bytes()).unwrap();
    let b_s1_id = crate::hash_utils::try_compute_git_blob_hash(b_s1.as_bytes()).unwrap();
    let b_s2_id = crate::hash_utils::try_compute_git_blob_hash(b_s2.as_bytes()).unwrap();

    let bud_base = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "budget base".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                file("b0.txt", &a_base, 0),
                file("b1.txt", &a_base, 0),
                file("b2.txt", &a_base, 0),
                file("b3.txt", &a_base, 0),
                file("b4.txt", &b_base, 0),
            ],
        }))
        .await
        .created_commit_id;

    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![bud_base.clone()],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let bud_s1 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "budget s1".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                file("b0.txt", &a_s1, 0),
                file("b1.txt", &a_s1, 0),
                file("b2.txt", &a_s1, 0),
                file("b3.txt", &a_s1, 0),
                file("b4.txt", &b_s1, 0),
            ],
        }))
        .await
        .created_commit_id;

    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![bud_base],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let bud_s2 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "budget s2".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                file("b0.txt", &a_s2, 0),
                file("b1.txt", &a_s2, 0),
                file("b2.txt", &a_s2, 0),
                file("b3.txt", &a_s2, 0),
                file("b4.txt", &b_s2, 0),
            ],
        }))
        .await
        .created_commit_id;

    let bud_merge = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![bud_s1, bud_s2],
                message: "budget merge".into(),
                bookmark_name: String::new(),
            }))],
        )
        .await;
    assert_eq!(bud_merge.conflicted_paths.len(), 5);

    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project,
            repo_id: repo,
            from_tree_id: String::new(),
            to_commit_id: bud_merge.wc_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    let mut inline_entries = Vec::new();
    for path in ["b0.txt", "b1.txt", "b2.txt", "b3.txt", "b4.txt"] {
        let content = co
            .changes
            .iter()
            .find(|c| c.path == path)
            .unwrap()
            .content
            .clone();
        assert!(content.len() <= super::MAX_INLINE_FILE_BYTES);
        inline_entries.push(ChangeEntry {
            path: path.into(),
            kind: ChangeKind::File as i32,
            content,
            ..Default::default()
        });
    }

    let _ = blobs.take_read_ids();
    let bud_snap = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws,
            min_seq: 0,
            actions: vec![],
            inline_changes: inline_entries,
        }))
        .await;
    let reads = blobs.take_read_ids();
    for path in ["b0.txt", "b1.txt", "b2.txt", "b3.txt"] {
        assert!(
            bud_snap.conflicted_paths.contains(&path.to_string()),
            "{path} should remain conflicted within 16 MiB budget"
        );
    }
    assert!(
        !bud_snap.conflicted_paths.contains(&"b4.txt".to_string()),
        "b4.txt exceeding 16 MiB cumulative budget must fall back to plain()"
    );
    assert!(
        !reads.contains(&b_base_id) && !reads.contains(&b_s1_id) && !reads.contains(&b_s2_id),
        "over-budget conflict-side blobs for b4.txt must not be read from BlobStore"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_changes_conflict_scan_caps_arity_and_replicated_input_bytes() {
    use crate::store::MemoryMetadataStore;

    let blobs = Arc::new(InlineConflictCountingBlobStore::new());
    let store = Arc::new(CompositeStore::new(
        Arc::new(MemoryMetadataStore::new()),
        blobs.clone(),
    ));
    let h = harness(store.clone());
    let project = unique("proj-carity");
    let repo = unique("repo-carity");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    let base_text = "base\n";
    let mut side_blob_ids =
        vec![crate::hash_utils::try_compute_git_blob_hash(base_text.as_bytes()).unwrap()];
    let base_c = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "base".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("conflict.txt", base_text, 0)],
        }))
        .await
        .created_commit_id;

    // Build 18 tiny divergent branches off `base_c` so merging 17 yields 33 simplified terms
    // (exactly MAX_CONFLICT_SCAN_TERMS) and merging 18 yields 35 simplified terms (> 33).
    let mut side_commits = Vec::with_capacity(18);
    for i in 0..18 {
        let content = format!("side-{i}\n");
        side_blob_ids
            .push(crate::hash_utils::try_compute_git_blob_hash(content.as_bytes()).unwrap());
        h.run(
            &ws,
            0,
            vec![act(action::Action::New(NewAction {
                parent_revisions: vec![base_c.clone()],
                message: String::new(),
                no_edit: false,
            }))],
        )
        .await;
        let cid = h
            .run_req(Request::new(RunActionsRequest {
                workspace_id: ws.clone(),
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: format!("side {i}"),
                    paths: vec![],
                }))],
                inline_changes: vec![file("conflict.txt", &content, 0)],
            }))
            .await
            .created_commit_id;
        side_commits.push(cid);
    }

    // 1. 17-side (33-term) conflict is at MAX_CONFLICT_SCAN_TERMS:
    //    - small materialized markers keep the conflict algebraic;
    //    - an incoming file whose `size_bytes * 33` exceeds MAX_CONFLICT_SCAN_TOTAL_BYTES (16 MiB)
    //      falls back to plain() with zero conflict-side blob reads even though every conflict-side
    //      blob is only a few bytes.
    let merge17 = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: side_commits[..17].to_vec(),
                message: "merge 17 sides".into(),
                bookmark_name: String::new(),
            }))],
        )
        .await;
    assert!(
        merge17
            .conflicted_paths
            .contains(&"conflict.txt".to_string())
    );
    let wc17 = store
        .get_commit(&project, &hex::decode(&merge17.wc_commit_id).unwrap())
        .await
        .unwrap();
    assert_eq!(
        wc17.root_tree_id.len(),
        super::snapshot::MAX_CONFLICT_SCAN_TERMS
    );

    let co17 = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            from_tree_id: String::new(),
            to_commit_id: merge17.wc_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    let mat17 = String::from_utf8(
        co17.changes
            .iter()
            .find(|c| c.path == "conflict.txt")
            .unwrap()
            .content
            .clone(),
    )
    .unwrap();

    let small_snap17 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file("conflict.txt", &mat17, 0)],
        }))
        .await;
    assert!(
        small_snap17
            .conflicted_paths
            .contains(&"conflict.txt".to_string()),
        "33-term conflict with small incoming content should stay conflicted"
    );

    let replicated_over_budget = format!("{}\n{mat17}", "p".repeat(600 * 1024));
    assert!(replicated_over_budget.len() <= super::MAX_INLINE_FILE_BYTES);
    assert!(
        (replicated_over_budget.len() as u64) * (super::snapshot::MAX_CONFLICT_SCAN_TERMS as u64)
            > super::snapshot::MAX_CONFLICT_SCAN_TOTAL_BYTES
    );

    let _ = blobs.take_read_ids();
    let big_in_snap17 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file("conflict.txt", &replicated_over_budget, 0)],
        }))
        .await;
    let reads17 = blobs.take_read_ids();
    assert!(
        !big_in_snap17
            .conflicted_paths
            .contains(&"conflict.txt".to_string()),
        "incoming size_bytes * term_count > 16 MiB must fall back to plain()"
    );
    assert!(
        side_blob_ids.iter().all(|id| !reads17.contains(id)),
        "over-budget replicated incoming content must not read any conflict-side blobs"
    );

    // 2. 18-side (35-term > MAX_CONFLICT_SCAN_TERMS) conflict falls back to plain() with zero
    //    conflict-side blob reads even when incoming content and all sides are tiny.
    let merge18 = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: side_commits,
                message: "merge 18 sides".into(),
                bookmark_name: String::new(),
            }))],
        )
        .await;
    assert!(
        merge18
            .conflicted_paths
            .contains(&"conflict.txt".to_string())
    );
    let wc18 = store
        .get_commit(&project, &hex::decode(&merge18.wc_commit_id).unwrap())
        .await
        .unwrap();
    assert_eq!(
        wc18.root_tree_id.len(),
        super::snapshot::MAX_CONFLICT_SCAN_TERMS + 2
    );

    let co18 = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project,
            repo_id: repo,
            from_tree_id: String::new(),
            to_commit_id: merge18.wc_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    let mat18 = String::from_utf8(
        co18.changes
            .iter()
            .find(|c| c.path == "conflict.txt")
            .unwrap()
            .content
            .clone(),
    )
    .unwrap();
    assert!(
        (mat18.len() as u64) * (wc18.root_tree_id.len() as u64)
            < super::snapshot::MAX_CONFLICT_SCAN_TOTAL_BYTES
    );

    let _ = blobs.take_read_ids();
    let snap18 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws,
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file("conflict.txt", &mat18, 0)],
        }))
        .await;
    let reads18 = blobs.take_read_ids();
    assert!(
        !snap18
            .conflicted_paths
            .contains(&"conflict.txt".to_string()),
        "high-arity conflict (> 33 terms) must fall back to plain()"
    );
    assert!(
        side_blob_ids.iter().all(|id| !reads18.contains(id)),
        "high-arity conflict (> 33 terms) must read zero conflict-side blobs"
    );
}

/// Builds a tree whose only entry `path` has one term per element of `terms`. Building each term
/// as its own tree keeps terms that cancel out (for example a symlink both added and removed) in
/// the path value instead of simplifying them away.
async fn single_path_conflict_tree(
    jj_store: &Arc<jj_lib::store::Store>,
    path: &jj_lib::repo_path::RepoPath,
    terms: Vec<Option<jj_lib::backend::TreeValue>>,
) -> jj_lib::merged_tree::MergedTree {
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;

    let mut tree_ids = Vec::with_capacity(terms.len());
    for term in terms {
        let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
            jj_store.clone(),
            jj_store.empty_tree_id().clone(),
        ));
        builder.set_or_remove(path.to_owned(), term);
        let tree = builder.write_tree().await.unwrap();
        tree_ids.push(tree.tree_ids().as_resolved().unwrap().clone());
    }
    MergedTree::new(
        jj_store.clone(),
        jj_lib::merge::Merge::from_vec(tree_ids),
        jj_lib::conflict_labels::ConflictLabels::unlabeled(),
    )
}

/// Runs `f` against a fresh in-memory repository, passing its store and project ID.
async fn with_snapshot_test_repo<F, Fut>(name: &str, f: F)
where
    F: FnOnce(Arc<CompositeStore>, String, Arc<jj_lib::store::Store>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    use jj_lib::repo::Repo as _;

    use super::engine::{RepoContext, run_jj_blocking};

    let store = Arc::new(CompositeStore::in_memory());
    let h = harness(store.clone());
    let project = unique(&format!("proj-{name}"));
    let repo = unique(&format!("repo-{name}"));
    h.open(&project, &repo, "").await;

    let ctx = RepoContext {
        store: store.clone(),
        project_id: project.clone(),
        repo_id: repo,
        identity: None,
        index_root: h._index_dir.path().to_path_buf(),
        kill_switch: crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        metrics: ServerMetrics::new(),
        repo_cache: Arc::new(super::engine::RepoCache::new(0)),
    };
    run_jj_blocking(move || async move {
        let loaded = ctx.load_at_single_head().await?;
        let jj_store = loaded.store().clone();
        f(store, project, jj_store).await;
        Ok(())
    })
    .await
    .unwrap();
}

async fn write_test_file(
    jj_store: &Arc<jj_lib::store::Store>,
    path: &jj_lib::repo_path::RepoPath,
    content: &[u8],
) -> jj_lib::backend::FileId {
    jj_store.write_file(path, &mut &content[..]).await.unwrap()
}

fn test_file_value(id: jj_lib::backend::FileId) -> Option<jj_lib::backend::TreeValue> {
    Some(jj_lib::backend::TreeValue::File {
        id,
        executable: false,
        copy_id: jj_lib::backend::CopyId::placeholder(),
    })
}

async fn test_symlink_value(
    jj_store: &Arc<jj_lib::store::Store>,
    path: &jj_lib::repo_path::RepoPath,
) -> Option<jj_lib::backend::TreeValue> {
    let id = jj_store.write_symlink(path, "target").await.unwrap();
    Some(jj_lib::backend::TreeValue::Symlink(id))
}

const CANCELED_SYMLINK_BASE: &[u8] = b"h1 base\nc1\nc2\nc3\nc4\nc5\nh2 base\n";
const CANCELED_SYMLINK_SIDE1: &[u8] = b"h1 side1\nc1\nc2\nc3\nc4\nc5\nh2 side1\n";
const CANCELED_SYMLINK_SIDE2: &[u8] = b"h1 side2\nc1\nc2\nc3\nc4\nc5\nh2 side2\n";

/// `[side1, symlink, symlink, base, side2]`: a file conflict plus a symlink term that is both
/// added and removed.
async fn canceled_symlink_conflict_tree(
    jj_store: &Arc<jj_lib::store::Store>,
    path: &jj_lib::repo_path::RepoPath,
) -> jj_lib::merged_tree::MergedTree {
    let side1 = write_test_file(jj_store, path, CANCELED_SYMLINK_SIDE1).await;
    let base = write_test_file(jj_store, path, CANCELED_SYMLINK_BASE).await;
    let side2 = write_test_file(jj_store, path, CANCELED_SYMLINK_SIDE2).await;
    let symlink = test_symlink_value(jj_store, path).await;
    single_path_conflict_tree(
        jj_store,
        path,
        vec![
            test_file_value(side1),
            symlink.clone(),
            symlink,
            test_file_value(base),
            test_file_value(side2),
        ],
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn diff_trees_to_changes_materializes_file_conflict_with_canceled_symlink_terms() {
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::repo_path::RepoPath;

    use super::snapshot::diff_trees_to_changes;

    with_snapshot_test_repo("diff-canceled", |_store, _project, jj_store| async move {
        let path = RepoPath::from_internal_string("f.txt").unwrap();
        let empty = MergedTree::resolved(jj_store.clone(), jj_store.empty_tree_id().clone());
        let tree = canceled_symlink_conflict_tree(&jj_store, path).await;

        let changes = diff_trees_to_changes(&jj_store, &empty, &tree, 1 << 20, 100)
            .await
            .unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].kind, ChangeKind::File as i32);
        let text = String::from_utf8(changes[0].content.clone()).unwrap();
        assert!(text.contains("<<<<<<<"), "{text}");
        assert!(
            text.contains("h1 side1") && text.contains("h1 side2"),
            "{text}"
        );
        assert!(!text.contains("Conflict:"), "{text}");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_change_partially_resolves_conflict_with_canceled_symlink_terms() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo_path::RepoPath;

    use super::snapshot::{
        InlineChangeKind, PreparedInlineChange, apply_inline_changes_to_tree, diff_trees_to_changes,
    };

    with_snapshot_test_repo("inline-canceled", |store, project, jj_store| async move {
        let path = RepoPath::from_internal_string("f.txt").unwrap();
        let empty = MergedTree::resolved(jj_store.clone(), jj_store.empty_tree_id().clone());
        let base_tree = canceled_symlink_conflict_tree(&jj_store, path).await;

        let materialized = diff_trees_to_changes(&jj_store, &empty, &base_tree, 1 << 20, 100)
            .await
            .unwrap()
            .remove(0)
            .content;
        let materialized = String::from_utf8(materialized).unwrap();
        // Resolve the first conflict block only, leaving the second one conflicted.
        let start = materialized.find("<<<<<<<").unwrap();
        let end_marker = materialized[start..].find(">>>>>>>").unwrap() + start;
        let end = materialized[end_marker..].find('\n').unwrap() + end_marker + 1;
        let edited = format!(
            "{}h1 resolved\n{}",
            &materialized[..start],
            &materialized[end..]
        );
        assert!(edited.contains("<<<<<<<"), "{edited}");

        let edited_id = write_test_file(&jj_store, path, edited.as_bytes()).await;
        let change = PreparedInlineChange {
            path: path.to_owned(),
            kind: InlineChangeKind::File,
            object_id: Some(edited_id.to_bytes()),
            size_bytes: edited.len() as u64,
        };
        let new_tree =
            apply_inline_changes_to_tree(&store, &project, &jj_store, &base_tree, &[change])
                .await
                .unwrap();

        let value = new_tree.path_value(path).await.unwrap();
        assert!(
            !value.is_resolved(),
            "partial resolution must stay conflicted"
        );
        assert!(
            value
                .iter()
                .all(|term| !matches!(term, Some(TreeValue::Symlink(_)))),
            "canceled symlink terms are dropped: {value:?}"
        );
        let rematerialized = diff_trees_to_changes(&jj_store, &empty, &new_tree, 1 << 20, 100)
            .await
            .unwrap()
            .remove(0)
            .content;
        let rematerialized = String::from_utf8(rematerialized).unwrap();
        assert!(
            rematerialized.starts_with("h1 resolved\n"),
            "{rematerialized}"
        );
        assert!(rematerialized.contains("h2 side1"), "{rematerialized}");
    })
    .await;
}

/// `[absent, symlink, symlink, base, side]` simplifies to `[absent, base, side]`, but the absent
/// side maps back to a symlink term. Writing content into that side must not reach
/// `with_new_file_ids` (which panics on a symlink receiving a file ID); the change is stored as a
/// plain file instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_change_into_side_backed_by_canceled_symlink_falls_back_to_plain_file() {
    use jj_lib::backend::TreeValue;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo_path::RepoPath;

    use super::snapshot::{InlineChangeKind, PreparedInlineChange, apply_inline_changes_to_tree};

    with_snapshot_test_repo("inline-panic", |store, project, jj_store| async move {
        let path = RepoPath::from_internal_string("f.txt").unwrap();
        let base = write_test_file(&jj_store, path, b"base\n").await;
        let side = write_test_file(&jj_store, path, b"side\n").await;
        let symlink = test_symlink_value(&jj_store, path).await;
        let base_tree = single_path_conflict_tree(
            &jj_store,
            path,
            vec![
                None,
                symlink.clone(),
                symlink,
                test_file_value(base),
                test_file_value(side),
            ],
        )
        .await;

        let edited = "<<<<<<< conflict 1 of 1\n\
                      +++++++ side #1\n\
                      new\n\
                      ------- base\n\
                      base\n\
                      +++++++ side #2\n\
                      side\n\
                      >>>>>>> conflict 1 of 1 ends\n";
        let edited_id = write_test_file(&jj_store, path, edited.as_bytes()).await;
        let change = PreparedInlineChange {
            path: path.to_owned(),
            kind: InlineChangeKind::File,
            object_id: Some(edited_id.to_bytes()),
            size_bytes: edited.len() as u64,
        };
        let new_tree =
            apply_inline_changes_to_tree(&store, &project, &jj_store, &base_tree, &[change])
                .await
                .unwrap();

        let value = new_tree.path_value(path).await.unwrap();
        match value.as_resolved() {
            Some(Some(TreeValue::File { id, .. })) => assert_eq!(id, &edited_id),
            other => panic!("expected a plain file with the written content, got {other:?}"),
        }
    })
    .await;
}
