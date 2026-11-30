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

use cc_common::cloudjj_v1::admin_server::Admin;
use cc_common::cloudjj_v1::workspaces_server::Workspaces;
use cc_common::cloudjj_v1::{
    Action, BookmarkSetAction, ChangeEntry, ChangeKind, CheckoutRequest, CloseWorkspaceRequest,
    CommitAction, DeleteRepositoryRequest, DescribeAction, GetStatsRequest, MergeAction,
    MirrorTreeRequest, NewAction, OpenWorkspaceRequest, OpenWorkspaceResponse, QueryRequest,
    RegisterProjectRequest, RunActionsRequest, RunActionsResponse, WriteChangesRequest, action,
};
use tonic::{Code, Request};

use super::{CloudJjWorkspacesService, WorkspacesConfig};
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
    svc: CloudJjWorkspacesService,
    store: Arc<CompositeStore>,
    _index_dir: tempfile::TempDir,
}

fn harness(store: Arc<CompositeStore>) -> Harness {
    let index_dir = tempfile::tempdir().unwrap();
    let config = WorkspacesConfig {
        index_dir: index_dir.path().to_path_buf(),
        flush_timeout: std::time::Duration::from_millis(300),
        ..WorkspacesConfig::default()
    };
    let svc = CloudJjWorkspacesService::new(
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

    async fn write(&self, ws: &str, first_seq: i64, changes: Vec<ChangeEntry>) -> i64 {
        self.svc
            .write_changes(Request::new(WriteChangesRequest {
                workspace_id: ws.into(),
                first_seq,
                changes,
            }))
            .await
            .unwrap()
            .into_inner()
            .applied_seq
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
    assert_eq!(opened.tree_id, cc_common::EMPTY_TREE_ID_HEX);

    // Reopening without a base is idempotent.
    let reopened = h.open(&project, &repo, "").await;
    assert_eq!(reopened.wc_commit_id, opened.wc_commit_id);
    assert_eq!(reopened.operation_id, opened.operation_id);

    let applied = h
        .write(
            &ws,
            1,
            vec![
                file("a.txt", "alpha\n", 1),
                file("dir/b.txt", "beta\n", 2),
                ChangeEntry {
                    path: "link".into(),
                    kind: ChangeKind::Symlink as i32,
                    symlink_target: "a.txt".into(),
                    seq: 3,
                    ..Default::default()
                },
            ],
        )
        .await;
    assert_eq!(applied, 3);

    let status = h.query(&ws, 3, "status", &[]).await;
    assert!(
        status.contains("Working copy changes:\nA a.txt\nA dir/b.txt\nA link\n"),
        "{status}"
    );
    assert!(status.contains("Working copy  (@) : "), "{status}");
    assert!(status.contains("Parent commit (@-): "), "{status}");

    let committed = h
        .run(
            &ws,
            3,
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
    assert!(show.contains("A dir/b.txt\n"), "{show}");
    let first_tree = field(&show, "Tree ID:").to_string();

    let names = h.query(&ws, 0, "diff", &["-r", "@-", "--name-only"]).await;
    assert_eq!(names, "a.txt\ndir/b.txt\nlink\n");
    let git_diff = h
        .query(&ws, 0, "diff", &["--from", "root()", "--to", "@-"])
        .await;
    assert!(
        git_diff.contains("diff --git a/a.txt b/a.txt\nnew file mode 100644"),
        "{git_diff}"
    );
    assert!(git_diff.contains("+alpha\n"), "{git_diff}");

    // Second edit, described in place and then sealed with `new`.
    h.write(&ws, 4, vec![file("a.txt", "alpha v2\n", 4)]).await;
    let described = h
        .run(
            &ws,
            4,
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

    // Checkout from the first tree to `@-` yields only the a.txt edit.
    let second = field(
        &h.query(&ws, 0, "show", &["@-", "--no-patch"]).await,
        "Commit ID:",
    )
    .to_string();
    let checkout = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            from_tree_id: first_tree.clone(),
            to_commit_id: second.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(checkout.commit_id, second);
    assert_eq!(checkout.changes.len(), 1);
    assert_eq!(checkout.changes[0].path, "a.txt");
    assert_eq!(checkout.changes[0].content, b"alpha v2\n");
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
    let paths: Vec<&str> = full.changes.iter().map(|c| c.path.as_str()).collect();
    assert_eq!(paths, ["a.txt", "dir/b.txt", "link"]);
    assert_eq!(full.changes[2].kind(), ChangeKind::Symlink);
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
    // `@` moved from the "second" stack onto an empty child of the merge, which carries the
    // first commit's a.txt.
    let wc_paths: Vec<&str> = merged
        .working_copy_changes
        .iter()
        .map(|c| c.path.as_str())
        .collect();
    assert_eq!(wc_paths, ["a.txt"]);
    assert_eq!(merged.working_copy_changes[0].content, b"alpha\n");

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
    let require = std::env::var("JJ_CC_REQUIRE_POSTGRES")
        .ok()
        .is_some_and(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "yes" | "YES"));
    let url = std::env::var("POSTGRES_URL")
        .ok()
        .or_else(|| std::env::var("DATABASE_URL").ok())
        .filter(|s| !s.trim().is_empty());
    let Some(url) = url else {
        assert!(
            !require,
            "{test_name}: JJ_CC_REQUIRE_POSTGRES is set without POSTGRES_URL or DATABASE_URL"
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
async fn write_changes_rejects_sequence_gaps_and_replays() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let ws = h
        .open(&unique("proj"), &unique("repo"), "")
        .await
        .workspace_id;
    let write = |first_seq: i64, seq: i64| {
        h.svc.write_changes(Request::new(WriteChangesRequest {
            workspace_id: ws.clone(),
            first_seq,
            changes: vec![file("x.txt", "x\n", seq)],
        }))
    };
    assert_eq!(
        write(2, 2).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(write(1, 2).await.unwrap_err().code(), Code::InvalidArgument);
    assert_eq!(write(1, 1).await.unwrap().into_inner().applied_seq, 1);
    assert_eq!(
        write(1, 1).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    let bad_path = h
        .svc
        .write_changes(Request::new(WriteChangesRequest {
            workspace_id: ws.clone(),
            first_seq: 2,
            changes: vec![file(".jj/repo", "x", 2)],
        }))
        .await
        .unwrap_err();
    assert_eq!(bad_path.code(), Code::InvalidArgument);

    // Waiting for a sequence number that never arrives times out instead of hanging.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 5,
            actions: vec![],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::DeadlineExceeded);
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
        subject: "actor/cloud-jj-agents/e0-smoke".into(),
        actor_uid: Some("uid-e0".into()),
        actor_name: Some("e0-smoke".into()),
        atespace: Some("cloud-jj-agents".into()),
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
    h.write(&ws, 1, vec![file("probe.txt", "verified\n", 1)])
        .await;
    let mut req = Request::new(RunActionsRequest {
        workspace_id: ws.clone(),
        min_seq: 1,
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
        "e0-smoke@cloud-jj-agents.actors.cloudjj.local"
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
    h.write(&ws, 1, vec![file("f.txt", "f\n", 1)]).await;
    h.run(
        &ws,
        1,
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

    // Without a configured Bazel CAS, MirrorTree explains how to enable it.
    let mirror = admin
        .mirror_tree(Request::new(MirrorTreeRequest {
            project_id: project.clone(),
            commit_id: "ab".repeat(20),
        }))
        .await
        .unwrap_err();
    assert_eq!(mirror.code(), Code::FailedPrecondition);

    let delete = || {
        admin.delete_repository(Request::new(DeleteRepositoryRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
        }))
    };
    assert!(delete().await.unwrap().into_inner().deleted);
    assert!(!delete().await.unwrap().into_inner().deleted);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repo_cache_advances_across_commits_and_sees_peer_replica_writes() {
    let store = Arc::new(CompositeStore::in_memory());
    let h1 = harness(Arc::clone(&store));
    let h2 = harness(Arc::clone(&store));
    let project = unique("proj");
    let repo = unique("repo");
    h1.svc
        .admin_service()
        .register_project(Request::new(RegisterProjectRequest {
            project_id: project.clone(),
            object_format: 1,
        }))
        .await
        .unwrap();

    // Open on replica 1 and make two consecutive commits on the cached ReadonlyRepo.
    let ws1 = h1.open(&project, &repo, "").await.workspace_id;
    h1.write(
        &ws1,
        1,
        vec![file("a.txt", "1\n", 1), file("b.txt", "2\n", 2)],
    )
    .await;
    let c1 = h1
        .run(
            &ws1,
            2,
            vec![act(action::Action::Commit(CommitAction {
                message: "c1".into(),
                paths: vec![],
            }))],
        )
        .await;
    assert!(!c1.created_commit_id.is_empty());

    h1.write(&ws1, 3, vec![file("c.txt", "3\n", 3)]).await;
    let c2 = h1
        .run(
            &ws1,
            3,
            vec![act(action::Action::Commit(CommitAction {
                message: "c2".into(),
                paths: vec![],
            }))],
        )
        .await;
    assert_ne!(c1.operation_id, c2.operation_id);

    // Replica 2 advances the same repository's op head; replica 1 must observe the new head
    // rather than serving a stale cached ReadonlyRepo.
    let ws2 = h2
        .svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            name: "peer".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    let q1 = h1
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws1,
            min_seq: 3,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_ne!(q1.operation_id, c2.operation_id);
    let q2 = h2
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws2,
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(q1.operation_id, q2.operation_id);
}
