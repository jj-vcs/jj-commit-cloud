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

//! Per-project Kubernetes ServiceAccount authorization policy (`JJ_SERVER_PROJECT_SA_ALLOWLIST`).
//!
//! # Cross-Process and RPC Boundaries
//! Evaluated inside [`super::AuthorizedStore`] on every project- and repository-scoped RPC so
//! `K8sServiceAccount` callers can access only projects explicitly bound to them (or `*`).

use std::collections::{HashMap, HashSet};

use tonic::Status;

use super::tokenreview::normalize_allowed_service_account;

/// Per-project Kubernetes ServiceAccount authorization policy parsed from
/// `--project-sa-allowlist` / `JJ_SERVER_PROJECT_SA_ALLOWLIST`.
///
/// Format: semicolon- or newline-separated `<project>=<sa1>,<sa2>` bindings, where `<project>`
/// is an exact project identifier or `*` for cluster-wide platform ServiceAccounts, and `<sa>`
/// is either `system:serviceaccount:<ns>:<name>` or `<ns>/<name>`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProjectAccessPolicy {
    per_project: HashMap<String, HashSet<String>>,
    wildcard: HashSet<String>,
}

impl ProjectAccessPolicy {
    pub fn parse(raw: &str) -> Result<Self, String> {
        let mut policy = Self::default();
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("JJ_SERVER_PROJECT_SA_ALLOWLIST must not be empty".into());
        }

        for segment in trimmed.split([';', '\n']) {
            let segment = segment.trim();
            if segment.is_empty() {
                continue;
            }
            let (proj_raw, rest) = segment.split_once('=').ok_or_else(|| {
                format!(
                    "invalid JJ_SERVER_PROJECT_SA_ALLOWLIST segment {segment:?}: expected '<project>=<sa>[,<sa>...]'"
                )
            })?;

            let project_key = validate_project_key(proj_raw)?;
            if rest.trim().is_empty() {
                return Err(format!(
                    "empty service-account list for project {project_key:?} in JJ_SERVER_PROJECT_SA_ALLOWLIST"
                ));
            }

            for token in rest.split(',') {
                let token = token.trim();
                if token.is_empty() {
                    return Err(format!(
                        "empty service-account entry for project {project_key:?} in JJ_SERVER_PROJECT_SA_ALLOWLIST"
                    ));
                }
                if token.contains('=') {
                    return Err(format!(
                        "invalid service-account entry {token:?} for project {project_key:?} in \
                         JJ_SERVER_PROJECT_SA_ALLOWLIST (separate project bindings with ';' or newline)"
                    ));
                }
                let sa_sub = normalize_allowed_service_account(token)?;
                policy.insert(&project_key, sa_sub);
            }
        }

        if policy.wildcard.is_empty() && policy.per_project.is_empty() {
            return Err(
                "JJ_SERVER_PROJECT_SA_ALLOWLIST must contain at least one <project>=<sa> rule"
                    .into(),
            );
        }

        Ok(policy)
    }

    fn insert(&mut self, project_key: &str, sa_sub: String) {
        if project_key == "*" {
            self.wildcard.insert(sa_sub);
        } else {
            self.per_project
                .entry(project_key.to_string())
                .or_default()
                .insert(sa_sub);
        }
    }

    pub fn is_service_account_allowed(&self, project_id: &str, sa_sub: &str) -> bool {
        if project_id.is_empty() || sa_sub.is_empty() {
            return false;
        }
        if self.wildcard.contains(sa_sub) {
            return true;
        }
        self.per_project
            .get(project_id)
            .is_some_and(|allowed| allowed.contains(sa_sub))
    }

    pub fn check_service_account(&self, project_id: &str, sa_sub: &str) -> Result<(), Status> {
        if self.is_service_account_allowed(project_id, sa_sub) {
            Ok(())
        } else {
            Err(Status::permission_denied(format!(
                "service account {sa_sub:?} is not authorized for this project"
            )))
        }
    }
}

fn validate_project_key(raw: &str) -> Result<String, String> {
    let key = raw.trim();
    if key.is_empty() {
        return Err("project key in JJ_SERVER_PROJECT_SA_ALLOWLIST must not be empty".into());
    }
    if key != "*" {
        crate::backend::validate_identifier(key, "project_id").map_err(|status| {
            format!(
                "invalid project key {key:?} in JJ_SERVER_PROJECT_SA_ALLOWLIST: {}",
                status.message()
            )
        })?;
    }
    Ok(key.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_wildcard_and_per_project_bindings() {
        let policy = ProjectAccessPolicy::parse(
            "*=jj-server-system/jj-build;proj-a=system:serviceaccount:ns1:sa1,ns2/sa2",
        )
        .unwrap();
        assert!(policy.is_service_account_allowed(
            "any-proj",
            "system:serviceaccount:jj-server-system:jj-build"
        ));
        assert!(policy.is_service_account_allowed("proj-a", "system:serviceaccount:ns1:sa1"));
        assert!(policy.is_service_account_allowed("proj-a", "system:serviceaccount:ns2:sa2"));
        assert!(!policy.is_service_account_allowed("proj-b", "system:serviceaccount:ns1:sa1"));
        assert_eq!(
            policy
                .check_service_account("proj-b", "system:serviceaccount:ns1:sa1")
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        // Blank and rule-free inputs fail closed.
        assert!(ProjectAccessPolicy::parse("").is_err());
        assert!(ProjectAccessPolicy::parse("   ").is_err());
        assert!(ProjectAccessPolicy::parse(";;;").is_err());
    }

    #[tokio::test]
    async fn authorized_store_enforces_project_sa_allowlist_without_masking_error() {
        use std::sync::Arc;

        use crate::auth::{AuthorizedStoreFactory, CallerIdentity, CallerKind};
        use crate::store::CompositeStore;

        let composite = Arc::new(CompositeStore::in_memory());
        composite.register_project("proj-a", None).await.unwrap();
        composite
            .register_repo_in_project("repo-a", Some("proj-a"), None)
            .await
            .unwrap();
        composite.register_project("proj-b", None).await.unwrap();
        composite
            .register_repo_in_project("repo-b", Some("proj-b"), None)
            .await
            .unwrap();

        let policy = Arc::new(
            ProjectAccessPolicy::parse("*=jj-server-system/admin;proj-a=ns1/sa-a").unwrap(),
        );
        let factory =
            AuthorizedStoreFactory::new(composite).with_project_access_policy(Some(policy));

        let sa_a = CallerIdentity {
            subject: "system:serviceaccount:ns1:sa-a".into(),
            actor_uid: None,
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            kind: CallerKind::K8sServiceAccount,
        };
        let wildcard_sa = CallerIdentity {
            subject: "system:serviceaccount:jj-server-system:admin".into(),
            actor_uid: None,
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            kind: CallerKind::K8sServiceAccount,
        };
        let oidc_user = CallerIdentity {
            subject: "alice@example.com".into(),
            actor_uid: None,
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            kind: CallerKind::OidcUser,
        };

        // Allowed SA can read/write proj-a and repo-a.
        let read_a = factory.authorize_read_identity(Some(&sa_a));
        assert!(read_a.get_op_heads("repo-a").await.is_ok());

        // Denied SA fails on proj-b / repo-b with PermissionDenied without leaking `proj-b`.
        let err: Status = read_a.get_op_heads("repo-b").await.unwrap_err().into();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert!(
            err.message().contains("not authorized for this project"),
            "unexpected message: {}",
            err.message()
        );
        assert!(
            !err.message().contains("proj-b"),
            "denial message must not leak foreign project_id: {}",
            err.message()
        );
        let write_a = factory.authorize_write_identity(Some(&sa_a)).unwrap();
        assert_eq!(
            write_a
                .register_project("proj-b", None)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            write_a
                .delete_repository("repo-b", None)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );

        // Wildcard SA and non-K8s callers are permitted on proj-b.
        let read_wild = factory.authorize_read_identity(Some(&wildcard_sa));
        assert!(read_wild.get_op_heads("repo-b").await.is_ok());
        let read_user = factory.authorize_read_identity(Some(&oidc_user));
        assert!(read_user.get_op_heads("repo-b").await.is_ok());
    }

    #[test]
    fn parse_rejects_empty_comma_tokens_equals_in_sa_and_invalid_project_keys() {
        // Valid forms: newline-separated, trailing semicolon, 128-char ASCII identifier.
        let max_len_proj = "p".repeat(128);
        let valid = format!("*=ns0/admin;\n{max_len_proj}=ns1/sa1,ns2/sa2;\nproj_1.2-a=ns3/sa3;");
        let policy = ProjectAccessPolicy::parse(&valid).unwrap();
        assert!(policy.is_service_account_allowed(&max_len_proj, "system:serviceaccount:ns2:sa2"));
        assert!(policy.is_service_account_allowed("proj_1.2-a", "system:serviceaccount:ns3:sa3"));

        // Denial message omits the target project_id.
        let err = policy
            .check_service_account("secret-proj", "system:serviceaccount:ns3:sa3")
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert!(!err.message().contains("secret-proj"));

        // Empty comma tokens and '=' inside SA tokens must fail closed.
        for malformed in [
            "proj-a=",
            "proj-a=ns1/sa1,",
            "proj-a=,ns1/sa1",
            "proj-a=ns1/sa1,,ns2/sa2",
            "proj-a=ns1/sa1, ,ns2/sa2",
            "proj-a=ns1/sa1=extra",
            "proj-a=ns1/sa1,proj-b=ns2/sa2",
        ] {
            assert!(
                ProjectAccessPolicy::parse(malformed).is_err(),
                "expected malformed allowlist {malformed:?} to fail"
            );
        }

        // Invalid non-'*' project keys (outside 1..=128 ASCII [A-Za-z0-9._-], or '.' / '..').
        let too_long = format!("{}=ns1/sa1", "p".repeat(129));
        for bad_key in [
            ".=ns1/sa1",
            "..=ns1/sa1",
            "a/b=ns1/sa1",
            "proj*a=ns1/sa1",
            "proj space=ns1/sa1",
            "proj:a=ns1/sa1",
            "proj\u{00e9}=ns1/sa1",
            too_long.as_str(),
        ] {
            assert!(
                ProjectAccessPolicy::parse(bad_key).is_err(),
                "expected invalid project key {bad_key:?} to fail"
            );
        }
    }

    #[tokio::test]
    async fn authorized_store_rejects_commit_scoped_writes_and_preserves_delete_workspace_idempotency()
     {
        use std::sync::Arc;

        use jj_server_common::workspace::WorkspaceState;

        use crate::auth::{AuthorizedStoreFactory, CallerIdentity, CallerKind};
        use crate::store::CompositeStore;

        let composite = Arc::new(CompositeStore::in_memory());
        composite.register_project("proj-a", None).await.unwrap();
        composite
            .register_repo_in_project("repo-a", Some("proj-a"), None)
            .await
            .unwrap();
        composite.register_project("proj-b", None).await.unwrap();
        composite
            .register_repo_in_project("repo-b", Some("proj-b"), None)
            .await
            .unwrap();

        let policy = Arc::new(ProjectAccessPolicy::parse("proj-a=ns1/sa-a").unwrap());
        let factory =
            AuthorizedStoreFactory::new(composite).with_project_access_policy(Some(policy));

        // Commit-scoped callers (which ServerAuthLayer marks `is_worker_for_actor: true`)
        // are rejected at authorize_write_identity with the commit-scoped error message.
        let commit_scoped = CallerIdentity {
            subject: "jj-build".into(),
            actor_uid: None,
            actor_name: None,
            atespace: None,
            is_worker_for_actor: true,
            kind: CallerKind::CommitScoped,
        };
        let err = factory
            .authorize_write_identity(Some(&commit_scoped))
            .err()
            .expect("commit-scoped caller must not obtain write access");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert!(
            err.message().contains("commit-scoped tokens"),
            "expected commit-scoped error message, got: {}",
            err.message()
        );

        let sa_a = CallerIdentity {
            subject: "system:serviceaccount:ns1:sa-a".into(),
            actor_uid: None,
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            kind: CallerKind::K8sServiceAccount,
        };
        let write_a = factory.authorize_write_identity(Some(&sa_a)).unwrap();

        // Deleting a workspace on an absent repo_id stays idempotent (`Ok(false)`) with ACL on.
        assert!(
            !write_a
                .delete_workspace("absent-repo", "default")
                .await
                .unwrap()
        );

        // Deleting a workspace on an unauthorized existing repo fails with PermissionDenied
        // and omits the foreign project_id.
        let err = write_a
            .delete_workspace("repo-b", "default")
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert!(!err.message().contains("proj-b"));

        // Creating and deleting a workspace on an authorized repo succeeds idempotently.
        #[allow(deprecated)]
        let ws = WorkspaceState {
            repo_id: "repo-a".into(),
            user: "sa-a".into(),
            workspace_name: "ws-1".into(),
            commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            operation_id: jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec(),
            tree_id: jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
            tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            conflict_labels: Vec::new(),
            sparse_patterns: vec![String::new()],
            sparse_patterns_set: true,
        };
        write_a
            .put_workspace_cas_for_project("proj-a", &ws, None)
            .await
            .unwrap();
        assert!(write_a.delete_workspace("repo-a", "ws-1").await.unwrap());
        assert!(!write_a.delete_workspace("repo-a", "ws-1").await.unwrap());
    }

    #[tokio::test]
    async fn authorized_store_enforces_object_publish_reconcile_and_rebind_toctou_acls() {
        use std::collections::HashMap;
        use std::sync::Arc;

        use bytes::Bytes;
        use jj_server_common::backend::{
            Commit, Signature, Timestamp, TreeEntry, TreeValue, tree_value,
        };
        use jj_server_common::op_store::{Operation, OperationMetadata, View};
        use jj_server_common::workspace::WorkspaceState;

        use crate::auth::{AuthorizedStoreFactory, CallerIdentity, CallerKind};
        use crate::hash_utils::{
            compute_git_tree_hash, hash_operation, hash_view, try_compute_git_blob_hash,
        };
        use crate::store::{
            CompositeStore, CompositeStoreConfig, MemoryBlobStore, MemoryMetadataStore,
            MetadataStore as _,
        };

        let meta = Arc::new(MemoryMetadataStore::new());
        let composite = Arc::new(CompositeStore::with_config(
            meta.clone(),
            Arc::new(MemoryBlobStore::new()),
            CompositeStoreConfig {
                registered_projects_cache_capacity: 16,
                ..Default::default()
            },
        ));
        composite.register_project("proj-a", None).await.unwrap();
        composite
            .register_repo_in_project("repo-a", Some("proj-a"), None)
            .await
            .unwrap();
        composite.register_project("proj-b", None).await.unwrap();
        composite
            .register_repo_in_project("repo-b", Some("proj-b"), None)
            .await
            .unwrap();

        let policy = Arc::new(ProjectAccessPolicy::parse("proj-a=ns1/sa-a").unwrap());
        let factory =
            AuthorizedStoreFactory::new(composite.clone()).with_project_access_policy(Some(policy));

        let sa_a = CallerIdentity {
            subject: "system:serviceaccount:ns1:sa-a".into(),
            actor_uid: None,
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            kind: CallerKind::K8sServiceAccount,
        };
        let read_a = factory.authorize_read_identity(Some(&sa_a));
        let write_a = factory.authorize_write_identity(Some(&sa_a)).unwrap();

        // Build valid content-addressed file, symlink, tree, and commit objects.
        let file_bytes = Bytes::from_static(b"hello acl");
        let file_id = try_compute_git_blob_hash(&file_bytes).unwrap();
        let symlink_target = "target/path";
        let symlink_id = try_compute_git_blob_hash(symlink_target.as_bytes()).unwrap();
        let tree_entries = vec![TreeEntry {
            name: "hello.txt".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(jj_server_common::backend::File {
                    id: file_id.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: Some(file_bytes.len() as u64),
                })),
            }),
        }];
        let tree_id = compute_git_tree_hash(&tree_entries).unwrap();
        let sig = Some(Signature {
            name: "Test".into(),
            email: "test@example.com".into(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_700_000_000_000,
                tz_offset: 0,
            }),
        });
        let make_commit = || Commit {
            commit_id: Vec::new(),
            parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            predecessors: Vec::new(),
            root_tree_id: vec![tree_id.clone()],
            conflict_labels: Vec::new(),
            change_id: vec![0x42; jj_server_common::CHANGE_ID_LENGTH],
            description: "acl test".into(),
            author: sig.clone(),
            committer: sig.clone(),
            secure_sig: None,
            external_ids: HashMap::new(),
            raw_git_commit: Vec::new(),
        };

        // Allowed SA writes and reads objects in proj-a (and via repo-a alias).
        write_a
            .put_file("repo-a", &file_id, file_bytes.clone())
            .await
            .unwrap();
        write_a
            .put_symlink("proj-a", &symlink_id, symlink_target)
            .await
            .unwrap();
        write_a
            .put_tree("proj-a", &tree_id, &tree_entries)
            .await
            .unwrap();
        let mut commit_a = make_commit();
        let commit_id = write_a.put_commit("repo-a", &mut commit_a).await.unwrap();

        assert!(read_a.has_commit("proj-a", &commit_id).await.unwrap());
        assert_eq!(
            read_a
                .get_commit("repo-a", &commit_id)
                .await
                .unwrap()
                .description,
            "acl test"
        );
        assert!(
            !read_a
                .list_commits_with_sync("proj-a", &[], 10, &[])
                .await
                .unwrap()
                .0
                .is_empty()
        );
        assert!(
            read_a
                .resolve_commit_prefix("proj-a", &hex::encode(&commit_id)[..8])
                .await
                .is_ok()
        );
        assert_eq!(
            read_a
                .get_tree_page("repo-a", &tree_id, "", 10)
                .await
                .unwrap()
                .0
                .len(),
            1
        );
        assert!(
            read_a
                .find_existing_trees("proj-a", std::slice::from_ref(&tree_id))
                .await
                .unwrap()
                .contains(&tree_id)
        );
        assert!(
            read_a
                .get_file_range_stream("repo-a", &file_id, 0, None)
                .await
                .is_ok()
        );
        assert_eq!(
            read_a.get_symlink("proj-a", &symlink_id).await.unwrap(),
            symlink_target
        );

        // Seed the same objects directly into proj-b so reads would succeed without ACLs.
        composite
            .put_file("proj-b", &file_id, file_bytes.clone())
            .await
            .unwrap();
        composite
            .put_symlink("proj-b", &symlink_id, symlink_target)
            .await
            .unwrap();
        composite
            .put_tree("proj-b", &tree_id, &tree_entries)
            .await
            .unwrap();
        composite
            .put_commit("proj-b", &commit_id, &commit_a)
            .await
            .unwrap();

        // Denied SA cannot write or read objects in proj-b (via proj-b or repo-b alias).
        let mut commit_b = make_commit();
        let temp_file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(temp_file.path(), &file_bytes).unwrap();
        for status in [
            write_a
                .put_file("proj-b", &file_id, file_bytes.clone())
                .await
                .unwrap_err(),
            write_a
                .put_file_from_temp_file(
                    "repo-b",
                    &file_id,
                    temp_file.path(),
                    file_bytes.len() as u64,
                )
                .await
                .unwrap_err(),
            write_a
                .put_symlink("repo-b", &symlink_id, symlink_target)
                .await
                .unwrap_err(),
            write_a
                .put_tree("proj-b", &tree_id, &tree_entries)
                .await
                .unwrap_err(),
            write_a
                .put_commit("repo-b", &mut commit_b)
                .await
                .unwrap_err(),
            read_a
                .get_commit("proj-b", &commit_id)
                .await
                .unwrap_err()
                .into(),
            read_a
                .has_commit("repo-b", &commit_id)
                .await
                .unwrap_err()
                .into(),
            read_a
                .list_commits_with_sync("proj-b", &[], 10, &[])
                .await
                .unwrap_err()
                .into(),
            read_a
                .resolve_commit_prefix("repo-b", &hex::encode(&commit_id)[..8])
                .await
                .unwrap_err()
                .into(),
            read_a
                .get_tree_page("proj-b", &tree_id, "", 10)
                .await
                .unwrap_err()
                .into(),
            read_a
                .find_existing_trees("repo-b", std::slice::from_ref(&tree_id))
                .await
                .unwrap_err()
                .into(),
            read_a
                .get_file_range_stream("proj-b", &file_id, 0, None)
                .await
                .unwrap_err()
                .into(),
            read_a
                .get_symlink("repo-b", &symlink_id)
                .await
                .unwrap_err()
                .into(),
        ] {
            assert_eq!(status.code(), tonic::Code::PermissionDenied, "{status}");
            assert!(!status.message().contains("proj-b"), "{status}");
        }

        // Publish operations and reconcile on repo-a (allowed) vs repo-b (denied).
        let view = View {
            head_ids: vec![commit_id.clone()],
            ..Default::default()
        };
        let view_id = hash_view(&view).unwrap();
        let make_op = |desc: &str| {
            let op = Operation {
                view_id: view_id.clone(),
                parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                metadata: Some(OperationMetadata {
                    start_time_millis: 1_700_000_000_000,
                    end_time_millis: 1_700_000_000_100,
                    description: desc.into(),
                    hostname: "host".into(),
                    username: "user".into(),
                    is_snapshot: false,
                    workspace_name: None,
                    attributes: HashMap::new(),
                }),
                commit_predecessors: Vec::new(),
                commit_predecessors_set: true,
            };
            let op_id = hash_operation(&op).unwrap();
            (op_id, op)
        };
        let (op1_id, op1) = make_op("op-1");
        let (op2_id, op2) = make_op("op-2");
        let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();

        // Allowed on repo-a via publish_operation_for_project and divergent reconcile_op_heads.
        write_a
            .publish_operation_for_project(
                "repo-a",
                "proj-a",
                &view_id,
                &view,
                &op1_id,
                &op1,
                std::slice::from_ref(&root_op),
            )
            .await
            .unwrap();
        write_a
            .publish_operation(
                "repo-a",
                &view_id,
                &view,
                &op2_id,
                &op2,
                std::slice::from_ref(&root_op),
            )
            .await
            .unwrap();
        assert_eq!(read_a.get_op_heads("repo-a").await.unwrap().len(), 2);
        let reconciled = write_a
            .reconcile_op_heads("repo-a", None, None)
            .await
            .unwrap();
        assert!(!reconciled.client_resolution_required);
        assert_eq!(reconciled.current_op_head_ids.len(), 1);
        assert!(
            read_a
                .get_operation("repo-a", &op1_id)
                .await
                .unwrap()
                .is_some()
        );
        assert!(read_a.get_view("repo-a", &view_id).await.unwrap().is_some());

        // Seed repo-b directly so reads/reconcile would succeed without ACLs.
        composite
            .publish_operation_for_project(
                "repo-b",
                "proj-b",
                &view_id,
                &view,
                &op1_id,
                &op1,
                std::slice::from_ref(&root_op),
            )
            .await
            .unwrap();
        for status in [
            write_a
                .publish_operation_for_project(
                    "repo-b",
                    "proj-b",
                    &view_id,
                    &view,
                    &op2_id,
                    &op2,
                    std::slice::from_ref(&root_op),
                )
                .await
                .unwrap_err(),
            write_a
                .publish_operation(
                    "repo-b",
                    &view_id,
                    &view,
                    &op2_id,
                    &op2,
                    std::slice::from_ref(&root_op),
                )
                .await
                .unwrap_err(),
            write_a
                .reconcile_op_heads("repo-b", None, None)
                .await
                .unwrap_err(),
            read_a
                .get_operation("repo-b", &op1_id)
                .await
                .unwrap_err()
                .into(),
            read_a
                .get_view("repo-b", &view_id)
                .await
                .unwrap_err()
                .into(),
            read_a
                .resolve_operation_prefix("repo-b", &hex::encode(&op1_id)[..8])
                .await
                .unwrap_err()
                .into(),
            read_a
                .list_workspaces_page("repo-b", None, 10, None)
                .await
                .unwrap_err()
                .into(),
        ] {
            assert_eq!(status.code(), tonic::Code::PermissionDenied, "{status}");
            assert!(!status.message().contains("proj-b"), "{status}");
        }

        // Cross-project rebind TOCTOU: before each call, warm `repo-rebound -> proj-a` in cache,
        // then delete and re-register `repo-rebound` under `proj-b` in underlying MetadataStore
        // with data. Every method must fail closed without leaking or mutating `proj-b`.
        let seed_stale_rebind = || {
            let composite = composite.clone();
            let meta = meta.clone();
            let view_id = view_id.clone();
            let view = view.clone();
            let op1_id = op1_id.clone();
            let op1 = op1.clone();
            let commit_id = commit_id.clone();
            let tree_id = tree_id.clone();
            async move {
                let _ = meta.delete_repository("repo-rebound", None).await;
                composite.evict_repo_project("repo-rebound");
                composite
                    .register_repo_in_project("repo-rebound", Some("proj-a"), None)
                    .await
                    .unwrap();
                assert_eq!(
                    composite
                        .resolve_repo_project("repo-rebound", "warm")
                        .await
                        .unwrap(),
                    "proj-a"
                );
                meta.delete_repository("repo-rebound", Some("proj-a"))
                    .await
                    .unwrap();
                meta.register_repo_in_project("repo-rebound", "proj-b", None)
                    .await
                    .unwrap();
                meta.put_view_for_project("repo-rebound", "proj-b", &view_id, &view)
                    .await
                    .unwrap();
                meta.put_operation_for_project("repo-rebound", "proj-b", &op1_id, &op1, false)
                    .await
                    .unwrap();
                #[allow(deprecated)]
                let ws_b = WorkspaceState {
                    repo_id: "repo-rebound".into(),
                    user: "bob".into(),
                    workspace_name: "ws-b".into(),
                    commit_id,
                    operation_id: op1_id,
                    tree_id: tree_id.clone(),
                    tree_ids: vec![tree_id],
                    conflict_labels: Vec::new(),
                    sparse_patterns: vec![String::new()],
                    sparse_patterns_set: true,
                };
                meta.put_workspace_cas_for_project("proj-b", &ws_b, None, false)
                    .await
                    .unwrap();
            }
        };

        let assert_blocked = |status: Status, label: &str| {
            assert_eq!(
                status.code(),
                tonic::Code::PermissionDenied,
                "expected PermissionDenied on {label}, got {status}"
            );
            assert!(
                !status.message().contains("proj-b"),
                "denial on {label} must not leak foreign project_id: {status}"
            );
        };

        seed_stale_rebind().await;
        assert_blocked(
            read_a
                .get_op_heads("repo-rebound")
                .await
                .unwrap_err()
                .into(),
            "get_op_heads",
        );

        seed_stale_rebind().await;
        assert_blocked(
            read_a
                .get_operation("repo-rebound", &op1_id)
                .await
                .unwrap_err()
                .into(),
            "get_operation",
        );

        seed_stale_rebind().await;
        assert_blocked(
            read_a
                .get_view("repo-rebound", &view_id)
                .await
                .unwrap_err()
                .into(),
            "get_view",
        );

        seed_stale_rebind().await;
        assert_blocked(
            read_a
                .resolve_operation_prefix("repo-rebound", &hex::encode(&op1_id)[..8])
                .await
                .unwrap_err()
                .into(),
            "resolve_operation_prefix",
        );

        seed_stale_rebind().await;
        assert_blocked(
            read_a
                .get_workspace("repo-rebound", "ws-b")
                .await
                .unwrap_err()
                .into(),
            "get_workspace",
        );

        seed_stale_rebind().await;
        assert_blocked(
            read_a
                .get_workspace_with_project("repo-rebound", "ws-b")
                .await
                .unwrap_err()
                .into(),
            "get_workspace_with_project",
        );

        seed_stale_rebind().await;
        assert_blocked(
            read_a
                .list_workspaces_page("repo-rebound", None, 10, None)
                .await
                .unwrap_err()
                .into(),
            "list_workspaces_page",
        );

        seed_stale_rebind().await;
        assert_blocked(
            write_a
                .put_view("repo-rebound", &view_id, &view)
                .await
                .unwrap_err(),
            "put_view",
        );

        seed_stale_rebind().await;
        assert_blocked(
            write_a
                .put_operation("repo-rebound", &op2_id, &op2)
                .await
                .unwrap_err(),
            "put_operation",
        );

        seed_stale_rebind().await;
        assert_blocked(
            write_a
                .update_op_heads("repo-rebound", std::slice::from_ref(&root_op), &op1_id)
                .await
                .unwrap_err(),
            "update_op_heads",
        );

        seed_stale_rebind().await;
        assert_blocked(
            write_a
                .publish_operation(
                    "repo-rebound",
                    &view_id,
                    &view,
                    &op2_id,
                    &op2,
                    std::slice::from_ref(&root_op),
                )
                .await
                .unwrap_err(),
            "publish_operation",
        );

        seed_stale_rebind().await;
        assert_blocked(
            write_a
                .reconcile_op_heads("repo-rebound", None, None)
                .await
                .unwrap_err(),
            "reconcile_op_heads",
        );

        seed_stale_rebind().await;
        assert_blocked(
            write_a
                .delete_workspace("repo-rebound", "ws-b")
                .await
                .unwrap_err(),
            "delete_workspace",
        );
        // Workspace in proj-b must remain intact.
        assert!(
            meta.get_workspace("repo-rebound", "ws-b")
                .await
                .unwrap()
                .is_some()
        );

        seed_stale_rebind().await;
        assert_blocked(
            write_a
                .delete_repository("repo-rebound", None)
                .await
                .unwrap_err(),
            "delete_repository(None) after stale rebind",
        );
        assert_eq!(
            meta.get_repo_project_id("repo-rebound")
                .await
                .unwrap()
                .as_deref(),
            Some("proj-b"),
            "repo-rebound in proj-b must remain intact"
        );

        // Explicit allowed project_id targeting a foreign repo (`repo-b` in `proj-b`) must
        // fail closed with PermissionDenied without disclosing `proj-b` on DeleteRepository,
        // verify_repo_project (BatchWrite / ResolveChangePrefix), and every `*_for_project`
        // method.
        #[allow(deprecated)]
        let ws_foreign_probe = WorkspaceState {
            repo_id: "repo-b".into(),
            user: "sa-a".into(),
            workspace_name: "probe".into(),
            commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            operation_id: jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec(),
            tree_id: jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
            tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            conflict_labels: Vec::new(),
            sparse_patterns: vec![String::new()],
            sparse_patterns_set: true,
        };
        assert_blocked(
            write_a
                .delete_repository("repo-b", Some("proj-a"))
                .await
                .unwrap_err(),
            "delete_repository(Some(proj-a)) on repo-b",
        );
        assert_blocked(
            read_a
                .verify_repo_project("repo-b", "proj-a", "batch writing objects")
                .await
                .unwrap_err()
                .into(),
            "verify_repo_project(repo-b, proj-a)",
        );
        assert_blocked(
            read_a
                .get_operation_for_project("repo-b", "proj-a", &op1_id)
                .await
                .unwrap_err()
                .into(),
            "get_operation_for_project(repo-b, proj-a)",
        );
        assert_blocked(
            read_a
                .get_view_for_project("repo-b", "proj-a", &view_id)
                .await
                .unwrap_err()
                .into(),
            "get_view_for_project(repo-b, proj-a)",
        );
        assert_blocked(
            read_a
                .has_view_for_project("repo-b", "proj-a", &view_id)
                .await
                .unwrap_err()
                .into(),
            "has_view_for_project(repo-b, proj-a)",
        );
        assert_blocked(
            write_a
                .publish_operation_for_project(
                    "repo-b",
                    "proj-a",
                    &view_id,
                    &view,
                    &op2_id,
                    &op2,
                    std::slice::from_ref(&root_op),
                )
                .await
                .unwrap_err(),
            "publish_operation_for_project(repo-b, proj-a)",
        );
        assert_blocked(
            write_a
                .put_workspace_cas_for_project("proj-a", &ws_foreign_probe, None)
                .await
                .unwrap_err(),
            "put_workspace_cas_for_project(proj-a, repo-b)",
        );
        assert_eq!(
            meta.get_repo_project_id("repo-b").await.unwrap().as_deref(),
            Some("proj-b"),
            "repo-b must remain untouched after denied delete_repository"
        );

        // Registering an existing repo bound to an unauthorized project must return
        // PERMISSION_DENIED without leaking the foreign project_id, while trimmed target
        // project_ids succeed for authorized repos.
        let err = write_a
            .register_repo_in_project("repo-b", Some("proj-a"), None)
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied, "{err}");
        assert!(
            !err.message().contains("proj-b"),
            "cross-project register_repo_in_project must not leak foreign project_id: {err}"
        );
        let bound = write_a
            .register_repo_in_project("repo-trimmed", Some("  proj-a  "), None)
            .await
            .unwrap();
        assert_eq!(bound, "proj-a");

        // When a caller IS authorized for both projects, cross-project mismatches preserve
        // ALREADY_EXISTS and FAILED_PRECONDITION identically.
        let both_policy =
            Arc::new(ProjectAccessPolicy::parse("proj-a=ns1/sa-both;proj-b=ns1/sa-both").unwrap());
        let both_factory = AuthorizedStoreFactory::new(composite.clone())
            .with_project_access_policy(Some(both_policy));
        let sa_both = CallerIdentity {
            subject: "system:serviceaccount:ns1:sa-both".into(),
            actor_uid: None,
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            kind: CallerKind::K8sServiceAccount,
        };
        let read_both = both_factory.authorize_read_identity(Some(&sa_both));
        let write_both = both_factory
            .authorize_write_identity(Some(&sa_both))
            .unwrap();
        assert_eq!(
            write_both
                .register_repo_in_project("repo-b", Some("proj-a"), None)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::AlreadyExists
        );
        assert_eq!(
            write_both
                .delete_repository("repo-b", Some("proj-a"))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        let verify_both_err: Status = read_both
            .verify_repo_project("repo-b", "proj-a", "batch writing objects")
            .await
            .unwrap_err()
            .into();
        assert_eq!(verify_both_err.code(), tonic::Code::FailedPrecondition);
        let get_op_both_err: Status = read_both
            .get_operation_for_project("repo-b", "proj-a", &op1_id)
            .await
            .unwrap_err()
            .into();
        assert_eq!(get_op_both_err.code(), tonic::Code::FailedPrecondition);

        // Stale cache eviction on denial: warm `repo-heal -> proj-b` in cache, then rebind
        // `repo-heal` to `proj-a` directly in MetadataStore. Calls through AuthorizedStore must
        // evict the stale `proj-b` entry and succeed against `proj-a` without sticky denials.
        composite
            .register_repo_in_project("repo-heal", Some("proj-b"), None)
            .await
            .unwrap();
        assert_eq!(
            composite
                .resolve_repo_project("repo-heal", "warm")
                .await
                .unwrap(),
            "proj-b"
        );
        meta.delete_repository("repo-heal", Some("proj-b"))
            .await
            .unwrap();
        meta.register_repo_in_project("repo-heal", "proj-a", None)
            .await
            .unwrap();
        assert!(read_a.get_op_heads("repo-heal").await.is_ok());
        assert!(read_a.has_commit("repo-heal", &commit_id).await.unwrap());

        // Stale cache healing for GetWorkspace and CheckWorkingCopyChanges
        // (`get_workspace` / `get_workspace_with_project`): warm `repo-heal-ws -> proj-b` in
        // cache, rebind to `proj-a` with a workspace, and verify atomic healing without
        // FAILED_PRECONDITION or foreign project disclosure.
        composite
            .register_repo_in_project("repo-heal-ws", Some("proj-b"), None)
            .await
            .unwrap();
        assert_eq!(
            composite
                .resolve_repo_project("repo-heal-ws", "warm")
                .await
                .unwrap(),
            "proj-b"
        );
        meta.delete_repository("repo-heal-ws", Some("proj-b"))
            .await
            .unwrap();
        meta.register_repo_in_project("repo-heal-ws", "proj-a", None)
            .await
            .unwrap();
        #[allow(deprecated)]
        let ws_heal = WorkspaceState {
            repo_id: "repo-heal-ws".into(),
            user: "sa-a".into(),
            workspace_name: "ws-heal".into(),
            commit_id: commit_id.clone(),
            operation_id: jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec(),
            tree_id: tree_id.clone(),
            tree_ids: vec![tree_id.clone()],
            conflict_labels: Vec::new(),
            sparse_patterns: vec![String::new()],
            sparse_patterns_set: true,
        };
        meta.put_workspace_cas_for_project("proj-a", &ws_heal, None, false)
            .await
            .unwrap();
        assert_eq!(
            read_a
                .get_workspace("repo-heal-ws", "ws-heal")
                .await
                .unwrap(),
            Some(ws_heal.clone())
        );
        // Re-warm stale `proj-b` indirectly isn't needed if we repeat on a fresh repo for
        // `get_workspace_with_project` (CheckWorkingCopyChanges path) as well.
        composite
            .register_repo_in_project("repo-heal-cwcc", Some("proj-b"), None)
            .await
            .unwrap();
        assert_eq!(
            composite
                .resolve_repo_project("repo-heal-cwcc", "warm")
                .await
                .unwrap(),
            "proj-b"
        );
        meta.delete_repository("repo-heal-cwcc", Some("proj-b"))
            .await
            .unwrap();
        meta.register_repo_in_project("repo-heal-cwcc", "proj-a", None)
            .await
            .unwrap();
        let mut ws_cwcc = ws_heal;
        ws_cwcc.repo_id = "repo-heal-cwcc".into();
        meta.put_workspace_cas_for_project("proj-a", &ws_cwcc, None, false)
            .await
            .unwrap();
        assert_eq!(
            read_a
                .get_workspace_with_project("repo-heal-cwcc", "ws-heal")
                .await
                .unwrap(),
            ("proj-a".to_string(), Some(ws_cwcc))
        );

        // Repeat specifically for namespace-scoped read starting with stale `proj-b` in cache.
        composite
            .register_repo_in_project("repo-heal-ns", Some("proj-b"), None)
            .await
            .unwrap();
        assert_eq!(
            composite
                .resolve_project_namespace("repo-heal-ns", "warm")
                .await
                .unwrap(),
            "proj-b"
        );
        meta.delete_repository("repo-heal-ns", Some("proj-b"))
            .await
            .unwrap();
        meta.register_repo_in_project("repo-heal-ns", "proj-a", None)
            .await
            .unwrap();
        assert!(read_a.has_commit("repo-heal-ns", &commit_id).await.unwrap());
    }

    struct TestAclMetadataStore {
        inner: std::sync::Arc<crate::store::MemoryMetadataStore>,
        get_repo_project_id_calls: std::sync::atomic::AtomicUsize,
        next_failed_precondition: std::sync::Mutex<Option<String>>,
    }

    impl TestAclMetadataStore {
        fn new(inner: std::sync::Arc<crate::store::MemoryMetadataStore>) -> Self {
            Self {
                inner,
                get_repo_project_id_calls: std::sync::atomic::AtomicUsize::new(0),
                next_failed_precondition: std::sync::Mutex::new(None),
            }
        }

        fn reset_repo_project_calls(&self) {
            self.get_repo_project_id_calls
                .store(0, std::sync::atomic::Ordering::SeqCst);
        }

        fn repo_project_calls(&self) -> usize {
            self.get_repo_project_id_calls
                .load(std::sync::atomic::Ordering::SeqCst)
        }

        fn inject_failed_precondition(&self, msg: impl Into<String>) {
            *self.next_failed_precondition.lock().unwrap() = Some(msg.into());
        }

        fn take_injected_precondition(&self) -> crate::store::StoreResult<()> {
            if let Some(msg) = self.next_failed_precondition.lock().unwrap().take() {
                return Err(crate::store::StoreError::FailedPrecondition(msg));
            }
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl crate::store::MetadataStore for TestAclMetadataStore {
        fn backend_name(&self) -> &'static str {
            self.inner.backend_name()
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
            self.get_repo_project_id_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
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
            self.take_injected_precondition()?;
            self.inner
                .register_repo_in_project(repo_id, project_id, name)
                .await
        }
        async fn delete_repository(
            &self,
            repo_id: &str,
            expected_project_id: Option<&str>,
        ) -> crate::store::StoreResult<bool> {
            self.take_injected_precondition()?;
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
        ) -> crate::store::StoreResult<HashSet<Vec<u8>>> {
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
        ) -> crate::store::StoreResult<HashSet<Vec<u8>>> {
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
        ) -> crate::store::StoreResult<HashMap<Vec<u8>, u64>> {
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
            self.take_injected_precondition()?;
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
                .resolve_operation_id_prefix_for_project(
                    repo_id,
                    expected_project_id,
                    min_id,
                    max_id,
                )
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
        #[allow(clippy::too_many_arguments)]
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
        ) -> crate::store::StoreResult<Option<jj_server_common::workspace::WorkspaceState>>
        {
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
        ) -> crate::store::StoreResult<(Vec<jj_server_common::workspace::WorkspaceState>, bool)>
        {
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

    #[tokio::test]
    async fn authorized_store_preserves_non_mismatch_failed_precondition_and_hides_foreign_mismatches()
     {
        use std::sync::Arc;

        use crate::auth::{AuthorizedStoreFactory, CallerIdentity, CallerKind};
        use crate::store::{
            CompositeStore, CompositeStoreConfig, MemoryBlobStore, MemoryMetadataStore,
        };

        let inner_meta = Arc::new(MemoryMetadataStore::new());
        let wrapped_meta = Arc::new(TestAclMetadataStore::new(inner_meta));
        let composite = Arc::new(CompositeStore::with_config(
            wrapped_meta.clone(),
            Arc::new(MemoryBlobStore::new()),
            CompositeStoreConfig {
                registered_projects_cache_capacity: 16,
                ..Default::default()
            },
        ));
        composite.register_project("proj-a", None).await.unwrap();
        composite
            .register_repo_in_project("repo-a", Some("proj-a"), None)
            .await
            .unwrap();
        composite.register_project("proj-b", None).await.unwrap();
        composite
            .register_repo_in_project("repo-b", Some("proj-b"), None)
            .await
            .unwrap();

        let policy = Arc::new(ProjectAccessPolicy::parse("proj-a=ns1/sa-a").unwrap());
        let factory =
            AuthorizedStoreFactory::new(composite).with_project_access_policy(Some(policy));
        let sa_a = CallerIdentity {
            subject: "system:serviceaccount:ns1:sa-a".into(),
            actor_uid: None,
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            kind: CallerKind::K8sServiceAccount,
        };
        let read_a = factory.authorize_read_identity(Some(&sa_a));
        let write_a = factory.authorize_write_identity(Some(&sa_a)).unwrap();
        let op_id = &jj_server_common::ROOT_OPERATION_ID_BYTES[..];

        // 1. Non-mismatch FailedPrecondition on an authorized repo stays FailedPrecondition.
        wrapped_meta.inject_failed_precondition("custom storage precondition");
        let err: Status = read_a
            .get_operation_for_project("repo-a", "proj-a", op_id)
            .await
            .unwrap_err()
            .into();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err}");
        assert_eq!(err.message(), "custom storage precondition");

        wrapped_meta
            .inject_failed_precondition("repository deletion in progress; retry DeleteRepository");
        let err: Status = write_a
            .delete_repository("repo-a", Some("proj-a"))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err}");
        assert_eq!(
            err.message(),
            "repository deletion in progress; retry DeleteRepository"
        );

        // 2. Non-mismatch FailedPrecondition on an absent/tombstoned repo also stays
        // FailedPrecondition (e.g., Spanner tombstone during RegisterRepository).
        wrapped_meta
            .inject_failed_precondition("repository deletion in progress; retry DeleteRepository");
        let err = write_a
            .register_repo_in_project("repo-tombstoned", Some("proj-a"), None)
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err}");
        assert_eq!(
            err.message(),
            "repository deletion in progress; retry DeleteRepository"
        );

        // 3. Foreign project mismatches fail closed with non-leaking PermissionDenied across
        // standard, unparsed `"belongs to project '"`, and custom mismatch messages.
        let err: Status = read_a
            .get_operation_for_project("repo-b", "proj-a", op_id)
            .await
            .unwrap_err()
            .into();
        assert_eq!(err.code(), tonic::Code::PermissionDenied, "{err}");
        assert!(!err.message().contains("proj-b"), "{err}");

        wrapped_meta
            .inject_failed_precondition("unexpected: repo-a belongs to project 'proj-b' (secret)");
        let err: Status = read_a
            .get_operation_for_project("repo-a", "proj-a", op_id)
            .await
            .unwrap_err()
            .into();
        assert_eq!(err.code(), tonic::Code::PermissionDenied, "{err}");
        assert!(!err.message().contains("proj-b"), "{err}");

        wrapped_meta.inject_failed_precondition("repo belongs to another project");
        let err: Status = read_a
            .get_operation_for_project("repo-b", "proj-a", op_id)
            .await
            .unwrap_err()
            .into();
        assert_eq!(err.code(), tonic::Code::PermissionDenied, "{err}");
        assert!(!err.message().contains("proj-b"), "{err}");
        assert!(!err.message().contains("another project"), "{err}");
    }

    #[tokio::test]
    async fn denied_probes_do_not_thrash_cached_repo_project_while_rebinds_and_deletes_heal() {
        use std::sync::Arc;

        use crate::auth::{AuthorizedStoreFactory, CallerIdentity, CallerKind};
        use crate::store::{
            CompositeStore, CompositeStoreConfig, MemoryBlobStore, MemoryMetadataStore,
            MetadataStore as _, StoreError,
        };

        let inner_meta = Arc::new(MemoryMetadataStore::new());
        let wrapped_meta = Arc::new(TestAclMetadataStore::new(inner_meta.clone()));
        let composite = Arc::new(CompositeStore::with_config(
            wrapped_meta.clone(),
            Arc::new(MemoryBlobStore::new()),
            CompositeStoreConfig {
                registered_projects_cache_capacity: 16,
                ..Default::default()
            },
        ));
        composite.register_project("proj-a", None).await.unwrap();
        composite.register_project("proj-b", None).await.unwrap();
        composite
            .register_repo_in_project("repo-b", Some("proj-b"), None)
            .await
            .unwrap();

        let policy =
            Arc::new(ProjectAccessPolicy::parse("proj-a=ns1/sa-a;proj-b=ns1/sa-b").unwrap());
        let factory =
            AuthorizedStoreFactory::new(composite.clone()).with_project_access_policy(Some(policy));
        let sa_a = CallerIdentity {
            subject: "system:serviceaccount:ns1:sa-a".into(),
            actor_uid: None,
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            kind: CallerKind::K8sServiceAccount,
        };
        let sa_b = CallerIdentity {
            subject: "system:serviceaccount:ns1:sa-b".into(),
            actor_uid: None,
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            kind: CallerKind::K8sServiceAccount,
        };
        let read_a = factory.authorize_read_identity(Some(&sa_a));
        let read_b = factory.authorize_read_identity(Some(&sa_b));
        let op_id = &jj_server_common::ROOT_OPERATION_ID_BYTES[..];
        let commit_id = &jj_server_common::ROOT_COMMIT_ID_BYTES[..];

        // Warm cache as legitimate owner sa-b and confirm cache hits require 0 metadata lookups.
        assert!(read_b.get_operation("repo-b", op_id).await.is_ok());
        wrapped_meta.reset_repo_project_calls();
        assert!(read_b.get_operation("repo-b", op_id).await.is_ok());
        assert!(read_b.has_commit("repo-b", commit_id).await.is_ok());
        assert_eq!(wrapped_meta.repo_project_calls(), 0);

        // Repeated denied probes from sa-a (both repo-scoped and namespace-scoped) verify the
        // live binding once per probe but MUST keep sa-b's hot cache entry intact.
        for _ in 0..3 {
            let err: Status = read_a
                .get_operation("repo-b", op_id)
                .await
                .unwrap_err()
                .into();
            assert_eq!(err.code(), tonic::Code::PermissionDenied);
            assert!(!err.message().contains("proj-b"));

            let err: Status = read_a
                .has_commit("repo-b", commit_id)
                .await
                .unwrap_err()
                .into();
            assert_eq!(err.code(), tonic::Code::PermissionDenied);
            assert!(!err.message().contains("proj-b"));
        }
        wrapped_meta.reset_repo_project_calls();
        assert!(read_b.get_operation("repo-b", op_id).await.is_ok());
        assert!(read_b.has_commit("repo-b", commit_id).await.is_ok());
        assert_eq!(
            wrapped_meta.repo_project_calls(),
            0,
            "denied probes must not evict an owner's valid hot repo_projects cache entry"
        );

        // Cold denied probe (`from_cache == false`) performs a single lookup and does not
        // immediately evict the newly populated valid cache entry.
        composite.evict_repo_project("repo-b");
        wrapped_meta.reset_repo_project_calls();
        let err: Status = read_a
            .get_operation("repo-b", op_id)
            .await
            .unwrap_err()
            .into();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert_eq!(wrapped_meta.repo_project_calls(), 1);
        wrapped_meta.reset_repo_project_calls();
        assert!(read_b.get_operation("repo-b", op_id).await.is_ok());
        assert_eq!(
            wrapped_meta.repo_project_calls(),
            0,
            "cold denied probe must not evict valid repo_projects cache entry"
        );

        // Cross-project rebind still heals immediately on cached denial for both repo and
        // namespace resolution.
        inner_meta
            .delete_repository("repo-b", Some("proj-b"))
            .await
            .unwrap();
        inner_meta
            .register_repo_in_project("repo-b", "proj-a", None)
            .await
            .unwrap();
        assert!(read_a.get_operation("repo-b", op_id).await.is_ok());
        // Cache was evicted on rebind; next lookup repopulates `proj-a` and subsequent calls hit.
        assert!(read_a.get_operation("repo-b", op_id).await.is_ok());
        wrapped_meta.reset_repo_project_calls();
        assert!(read_a.get_operation("repo-b", op_id).await.is_ok());
        assert_eq!(wrapped_meta.repo_project_calls(), 0);

        // Deletion still evicts the stale cached entry and returns RepoNotFound.
        inner_meta
            .delete_repository("repo-b", Some("proj-a"))
            .await
            .unwrap();
        assert!(matches!(
            read_b.get_operation("repo-b", op_id).await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            composite
                .resolve_repo_project("repo-b", "after delete")
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));
    }
}
