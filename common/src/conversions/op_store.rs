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

//! Conversions between `jj_lib::op_store` domain types and `cc_common::op_store` protobufs.
//!
//! # Cross-Process and RPC Boundaries
//! Milestone 1 `View` proto has no wire fields for tags (`local_tags`, `remote_views[*].tags`) or
//! Git refs (`git_refs`, `git_heads`), and encodes `remote_bookmarks` keys as
//! `"<bookmark>@<remote>"` decoded with `rsplit_once('@')`. `view_to_proto` and `view_from_proto`
//! fail closed with `OpStoreError::Other` rather than silently dropping unsupported fields,
//! accepting empty/malformed map keys, decoding invalid `CommitId` digest lengths or empty
//! `head_ids`, or allowing missing/absent `RefTarget`s where required.

use std::collections::{BTreeMap, HashMap, HashSet};

use jj_lib::backend::{CommitId, MillisSinceEpoch, Timestamp};
use jj_lib::object_id::ObjectId;
use jj_lib::op_store::{
    OpStoreError, OpStoreResult, Operation, OperationId, OperationMetadata, RefTarget, RemoteRef,
    RemoteRefState, RemoteView, TimestampRange, View, ViewId,
};
use jj_lib::ref_name::{RefNameBuf, RemoteNameBuf, WorkspaceNameBuf};

use crate::op_store as pb;

pub fn ref_target_to_proto(target: &RefTarget) -> pb::RefTarget {
    let removes = target
        .present_removes()
        .map(|id| pb::RefTargetTerm {
            commit_id: id.as_bytes().to_vec(),
        })
        .collect();
    let adds = target
        .present_adds()
        .map(|id| pb::RefTargetTerm {
            commit_id: id.as_bytes().to_vec(),
        })
        .collect();
    pb::RefTarget { removes, adds }
}

fn parse_commit_id(bytes: &[u8], field: &str) -> OpStoreResult<CommitId> {
    if bytes.len() != crate::COMMIT_ID_LENGTH {
        return Err(OpStoreError::Other(
            format!(
                "proto {field} must be {} bytes (got {} bytes)",
                crate::COMMIT_ID_LENGTH,
                bytes.len()
            )
            .into(),
        ));
    }
    Ok(CommitId::from_bytes(bytes))
}

pub fn ref_target_from_proto(target: &pb::RefTarget) -> OpStoreResult<RefTarget> {
    let removed_ids = target
        .removes
        .iter()
        .map(|t| parse_commit_id(&t.commit_id, "RefTarget.removes.commit_id"))
        .collect::<OpStoreResult<Vec<_>>>()?;
    let added_ids = target
        .adds
        .iter()
        .map(|t| parse_commit_id(&t.commit_id, "RefTarget.adds.commit_id"))
        .collect::<OpStoreResult<Vec<_>>>()?;
    Ok(RefTarget::from_legacy_form(removed_ids, added_ids))
}

pub fn operation_to_proto(op: &Operation) -> pb::Operation {
    let metadata = pb::OperationMetadata {
        start_time_millis: op.metadata.time.start.timestamp.0,
        end_time_millis: op.metadata.time.end.timestamp.0,
        description: op.metadata.description.clone(),
        hostname: op.metadata.hostname.clone(),
        username: op.metadata.username.clone(),
        is_snapshot: op.metadata.is_snapshot,
        workspace_name: op
            .metadata
            .workspace_name
            .as_ref()
            .map(|w| w.as_str().to_string()),
        attributes: op
            .metadata
            .attributes
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
    };
    let commit_predecessors = match &op.commit_predecessors {
        Some(map) => map
            .iter()
            .map(|(k, v)| pb::CommitPredecessors {
                commit_id: k.as_bytes().to_vec(),
                predecessor_ids: v.iter().map(|id| id.as_bytes().to_vec()).collect(),
            })
            .collect(),
        None => vec![],
    };

    pb::Operation {
        view_id: op.view_id.as_bytes().to_vec(),
        parents: op.parents.iter().map(|p| p.as_bytes().to_vec()).collect(),
        metadata: Some(metadata),
        commit_predecessors,
        commit_predecessors_set: op.commit_predecessors.is_some(),
    }
}

pub fn operation_from_proto(mut op: pb::Operation) -> Operation {
    let meta = op.metadata.take().unwrap_or_default();
    let start_ts = Timestamp {
        timestamp: MillisSinceEpoch(meta.start_time_millis),
        tz_offset: 0,
    };
    let end_ts = Timestamp {
        timestamp: MillisSinceEpoch(meta.end_time_millis),
        tz_offset: 0,
    };
    let metadata = OperationMetadata {
        time: TimestampRange {
            start: start_ts,
            end: end_ts,
        },
        description: meta.description,
        hostname: meta.hostname,
        username: meta.username,
        is_snapshot: meta.is_snapshot,
        workspace_name: meta.workspace_name.map(WorkspaceNameBuf::from),
        attributes: meta.attributes.into_iter().collect(),
    };
    let commit_predecessors = if op.commit_predecessors_set {
        let mut map = BTreeMap::new();
        for p in op.commit_predecessors {
            let key = CommitId::from_bytes(&p.commit_id);
            let val = p
                .predecessor_ids
                .iter()
                .map(|id| CommitId::from_bytes(id))
                .collect();
            map.insert(key, val);
        }
        Some(map)
    } else {
        None
    };

    Operation {
        view_id: ViewId::from_bytes(&op.view_id),
        parents: op
            .parents
            .iter()
            .map(|p| OperationId::from_bytes(p))
            .collect(),
        metadata,
        commit_predecessors,
    }
}

fn validate_commit_id_len(id: &CommitId, field: &str) -> OpStoreResult<()> {
    if id.as_bytes().len() != crate::COMMIT_ID_LENGTH {
        return Err(OpStoreError::Other(
            format!(
                "{field} must be {} bytes (got {} bytes)",
                crate::COMMIT_ID_LENGTH,
                id.as_bytes().len()
            )
            .into(),
        ));
    }
    Ok(())
}

fn validate_ref_target_commit_ids(target: &RefTarget, field: &str) -> OpStoreResult<()> {
    for id in target.present_removes() {
        validate_commit_id_len(id, field)?;
    }
    for id in target.present_adds() {
        validate_commit_id_len(id, field)?;
    }
    Ok(())
}

pub fn view_to_proto(view: &View) -> OpStoreResult<pb::View> {
    if !view.local_tags.is_empty() {
        return Err(OpStoreError::Other(
            format!(
                "local_tags ({} entries) are not yet supported in Commit Cloud M1 View proto",
                view.local_tags.len()
            )
            .into(),
        ));
    }
    if !view.git_refs.is_empty() {
        return Err(OpStoreError::Other(
            format!(
                "git_refs ({} entries) are not yet supported in Commit Cloud M1 View proto",
                view.git_refs.len()
            )
            .into(),
        ));
    }
    if !view.git_heads.is_empty() {
        return Err(OpStoreError::Other(
            format!(
                "git_heads ({} entries) are not yet supported in Commit Cloud M1 View proto",
                view.git_heads.len()
            )
            .into(),
        ));
    }
    if view.head_ids.is_empty() {
        return Err(OpStoreError::Other(
            "View.head_ids must not be empty".into(),
        ));
    }

    let mut head_ids = Vec::with_capacity(view.head_ids.len());
    for id in &view.head_ids {
        validate_commit_id_len(id, "View.head_ids")?;
        head_ids.push(id.as_bytes().to_vec());
    }
    let mut wc_commit_ids = HashMap::with_capacity(view.wc_commit_ids.len());
    for (k, v) in &view.wc_commit_ids {
        if k.as_str().is_empty() {
            return Err(OpStoreError::Other(
                "wc_commit_ids key (workspace name) must not be empty".into(),
            ));
        }
        validate_commit_id_len(v, "View.wc_commit_ids")?;
        wc_commit_ids.insert(k.as_str().to_string(), v.as_bytes().to_vec());
    }
    let mut local_bookmarks = HashMap::with_capacity(view.local_bookmarks.len());
    for (k, v) in &view.local_bookmarks {
        if k.as_str().is_empty() {
            return Err(OpStoreError::Other(
                "local_bookmarks key (bookmark name) must not be empty".into(),
            ));
        }
        validate_ref_target_commit_ids(v, "View.local_bookmarks")?;
        if v.simplify().is_absent() {
            return Err(OpStoreError::Other(
                format!(
                    "View.local_bookmarks[{:?}] must not have an absent RefTarget",
                    k.as_str()
                )
                .into(),
            ));
        }
        local_bookmarks.insert(k.as_str().to_string(), ref_target_to_proto(v));
    }
    let mut remote_bookmarks = HashMap::new();
    for (remote_name, remote_view) in &view.remote_views {
        if remote_name.as_str().is_empty() {
            return Err(OpStoreError::Other("remote name must not be empty".into()));
        }
        if remote_name.as_str().contains('@') {
            return Err(OpStoreError::Other(
                format!(
                    "remote name '{}' contains '@', which is not supported in Commit Cloud M1 View remote_bookmarks encoding",
                    remote_name.as_str()
                )
                .into(),
            ));
        }
        if !remote_view.tags.is_empty() {
            return Err(OpStoreError::Other(
                format!(
                    "remote tags on remote '{}' ({} entries) are not yet supported in Commit Cloud M1 View proto",
                    remote_name.as_str(),
                    remote_view.tags.len()
                )
                .into(),
            ));
        }
        for (bookmark_name, remote_ref) in &remote_view.bookmarks {
            if bookmark_name.as_str().is_empty() {
                return Err(OpStoreError::Other(
                    format!(
                        "remote bookmark name on remote '{}' must not be empty",
                        remote_name.as_str()
                    )
                    .into(),
                ));
            }
            validate_ref_target_commit_ids(&remote_ref.target, "View.remote_bookmarks")?;
            let is_tracked = remote_ref.state == RemoteRefState::Tracked;
            if !is_tracked && remote_ref.target.simplify().is_absent() {
                return Err(OpStoreError::Other(
                    format!(
                        "View.remote_bookmarks['{}@{}'] must not have an absent RefTarget when untracked",
                        bookmark_name.as_str(),
                        remote_name.as_str()
                    )
                    .into(),
                ));
            }
            let key = format!("{}@{}", bookmark_name.as_str(), remote_name.as_str());
            remote_bookmarks.insert(
                key,
                pb::RemoteRef {
                    target: Some(ref_target_to_proto(&remote_ref.target)),
                    is_tracked,
                },
            );
        }
    }

    Ok(pb::View {
        head_ids,
        wc_commit_ids,
        local_bookmarks,
        remote_bookmarks,
    })
}

pub fn view_from_proto(view: pb::View) -> OpStoreResult<View> {
    if view.head_ids.is_empty() {
        return Err(OpStoreError::Other(
            "proto View.head_ids must not be empty".into(),
        ));
    }
    let head_ids = view
        .head_ids
        .iter()
        .map(|id| parse_commit_id(id, "View.head_ids"))
        .collect::<OpStoreResult<HashSet<_>>>()?;
    let mut wc_commit_ids = BTreeMap::new();
    for (k, v) in view.wc_commit_ids {
        if k.is_empty() {
            return Err(OpStoreError::Other(
                "proto View wc_commit_ids key (workspace name) must not be empty".into(),
            ));
        }
        wc_commit_ids.insert(
            WorkspaceNameBuf::from(k),
            parse_commit_id(&v, "View.wc_commit_ids")?,
        );
    }
    let mut local_bookmarks = BTreeMap::new();
    for (k, v) in &view.local_bookmarks {
        if k.is_empty() {
            return Err(OpStoreError::Other(
                "proto View local_bookmarks key (bookmark name) must not be empty".into(),
            ));
        }
        let target = ref_target_from_proto(v)?.simplify();
        if target.is_absent() {
            return Err(OpStoreError::Other(
                format!("proto View.local_bookmarks[{k:?}] must not have an absent RefTarget")
                    .into(),
            ));
        }
        local_bookmarks.insert(RefNameBuf::from(k.as_str()), target);
    }
    let mut remote_views: BTreeMap<RemoteNameBuf, RemoteView> = BTreeMap::new();
    for (key, remote_ref_proto) in &view.remote_bookmarks {
        let Some((b_str, r_str)) = key.rsplit_once('@') else {
            return Err(OpStoreError::Other(
                format!(
                    "proto View remote_bookmarks key '{key}' must use '<bookmark>@<remote>' format"
                )
                .into(),
            ));
        };
        if b_str.is_empty() || r_str.is_empty() {
            return Err(OpStoreError::Other(
                format!(
                    "proto View remote_bookmarks key '{key}' must have non-empty bookmark and remote names"
                )
                .into(),
            ));
        }
        let target_proto = remote_ref_proto.target.as_ref().ok_or_else(|| {
            OpStoreError::Other(
                format!("proto View.remote_bookmarks[{key:?}] must contain a RefTarget").into(),
            )
        })?;
        let target = ref_target_from_proto(target_proto)?.simplify();
        if !remote_ref_proto.is_tracked && target.is_absent() {
            return Err(OpStoreError::Other(
                format!(
                    "proto View.remote_bookmarks[{key:?}] must not have an absent RefTarget when untracked"
                )
                .into(),
            ));
        }
        let remote_ref = RemoteRef {
            target,
            state: if remote_ref_proto.is_tracked {
                RemoteRefState::Tracked
            } else {
                RemoteRefState::New
            },
        };
        let r_name = RemoteNameBuf::from(r_str);
        let b_name = RefNameBuf::from(b_str);
        remote_views
            .entry(r_name)
            .or_default()
            .bookmarks
            .insert(b_name, remote_ref);
    }

    Ok(View {
        head_ids,
        wc_commit_ids,
        local_bookmarks,
        local_tags: BTreeMap::new(),
        remote_views,
        git_refs: BTreeMap::new(),
        git_heads: BTreeMap::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use jj_lib::ref_name::GitRefNameBuf;

    fn sample_commit_id(byte: u8) -> CommitId {
        CommitId::from_bytes(&[byte; crate::COMMIT_ID_LENGTH])
    }

    fn base_view() -> View {
        View::make_root(CommitId::from_bytes(&crate::ROOT_COMMIT_ID_BYTES))
    }

    #[test]
    fn view_to_proto_rejects_local_tags() {
        let mut view = base_view();
        view.local_tags.insert(
            RefNameBuf::from("v1.0.0"),
            RefTarget::normal(sample_commit_id(0x11)),
        );
        let err = view_to_proto(&view).expect_err("non-empty local_tags must fail");
        assert!(matches!(err, OpStoreError::Other(_)));
        assert!(
            err.to_string().contains("local_tags"),
            "unexpected error message: {err}"
        );
    }

    #[test]
    fn view_to_proto_rejects_remote_tags() {
        let mut view = base_view();
        let mut remote_view = RemoteView::default();
        remote_view.tags.insert(
            RefNameBuf::from("v1.0.0"),
            RemoteRef {
                target: RefTarget::normal(sample_commit_id(0x22)),
                state: RemoteRefState::Tracked,
            },
        );
        view.remote_views
            .insert(RemoteNameBuf::from("origin"), remote_view);

        let err = view_to_proto(&view).expect_err("non-empty remote tags must fail");
        assert!(matches!(err, OpStoreError::Other(_)));
        assert!(
            err.to_string().contains("remote tags"),
            "unexpected error message: {err}"
        );
    }

    #[test]
    fn view_to_proto_rejects_git_refs() {
        let mut view = base_view();
        view.git_refs.insert(
            GitRefNameBuf::from("refs/heads/main"),
            RefTarget::normal(sample_commit_id(0x33)),
        );
        let err = view_to_proto(&view).expect_err("non-empty git_refs must fail");
        assert!(matches!(err, OpStoreError::Other(_)));
        assert!(
            err.to_string().contains("git_refs"),
            "unexpected error message: {err}"
        );
    }

    #[test]
    fn view_to_proto_rejects_git_heads() {
        let mut view = base_view();
        view.git_heads.insert(
            WorkspaceNameBuf::from("default"),
            RefTarget::normal(sample_commit_id(0x44)),
        );
        let err = view_to_proto(&view).expect_err("non-empty git_heads must fail");
        assert!(matches!(err, OpStoreError::Other(_)));
        assert!(
            err.to_string().contains("git_heads"),
            "unexpected error message: {err}"
        );
    }

    #[test]
    fn view_to_proto_rejects_remote_name_containing_at() {
        let mut view_with_bookmark = base_view();
        let mut remote_view = RemoteView::default();
        remote_view.bookmarks.insert(
            RefNameBuf::from("main"),
            RemoteRef {
                target: RefTarget::normal(sample_commit_id(0x55)),
                state: RemoteRefState::Tracked,
            },
        );
        view_with_bookmark
            .remote_views
            .insert(RemoteNameBuf::from("team@origin"), remote_view);

        let err = view_to_proto(&view_with_bookmark)
            .expect_err("remote name containing '@' must be rejected");
        assert!(matches!(err, OpStoreError::Other(_)));
        assert!(
            err.to_string().contains("team@origin"),
            "unexpected error message: {err}"
        );

        // Even an empty RemoteView under a remote containing '@' is rejected.
        let mut view_empty_remote = base_view();
        view_empty_remote
            .remote_views
            .insert(RemoteNameBuf::from("bad@remote"), RemoteView::default());
        assert!(matches!(
            view_to_proto(&view_empty_remote),
            Err(OpStoreError::Other(_))
        ));
    }

    #[test]
    fn view_roundtrips_bookmark_name_containing_at_with_valid_remote() {
        let commit_a = sample_commit_id(0xaa);
        let commit_b = sample_commit_id(0xbb);

        let mut view = base_view();
        view.head_ids.insert(commit_a.clone());
        let mut remote_view = RemoteView::default();
        remote_view.bookmarks.insert(
            RefNameBuf::from("user@feat"),
            RemoteRef {
                target: RefTarget::normal(commit_a.clone()),
                state: RemoteRefState::Tracked,
            },
        );
        remote_view.bookmarks.insert(
            RefNameBuf::from("a@b@c"),
            RemoteRef {
                target: RefTarget::normal(commit_b.clone()),
                state: RemoteRefState::New,
            },
        );
        view.remote_views
            .insert(RemoteNameBuf::from("origin"), remote_view);

        let proto = view_to_proto(&view).expect("bookmark containing '@' must encode cleanly");
        assert!(proto.remote_bookmarks.contains_key("user@feat@origin"));
        assert!(proto.remote_bookmarks.contains_key("a@b@c@origin"));

        let decoded = view_from_proto(proto).expect("valid proto View must decode cleanly");
        assert_eq!(decoded, view);
        let origin = decoded
            .remote_views
            .get(&RemoteNameBuf::from("origin"))
            .expect("origin remote must round-trip");
        assert_eq!(
            origin
                .bookmarks
                .get(&RefNameBuf::from("user@feat"))
                .map(|r| (&r.target, r.state)),
            Some((&RefTarget::normal(commit_a), RemoteRefState::Tracked))
        );
        assert_eq!(
            origin
                .bookmarks
                .get(&RefNameBuf::from("a@b@c"))
                .map(|r| (&r.target, r.state)),
            Some((&RefTarget::normal(commit_b), RemoteRefState::New))
        );
    }

    #[test]
    fn view_to_proto_rejects_empty_keys() {
        // Empty workspace name in wc_commit_ids.
        let mut empty_ws = base_view();
        empty_ws
            .wc_commit_ids
            .insert(WorkspaceNameBuf::from(""), sample_commit_id(0x11));
        assert!(matches!(
            view_to_proto(&empty_ws),
            Err(OpStoreError::Other(_))
        ));

        // Empty local bookmark name in local_bookmarks.
        let mut empty_local_bm = base_view();
        empty_local_bm.local_bookmarks.insert(
            RefNameBuf::from(""),
            RefTarget::normal(sample_commit_id(0x22)),
        );
        assert!(matches!(
            view_to_proto(&empty_local_bm),
            Err(OpStoreError::Other(_))
        ));

        // Empty remote name with a bookmark.
        let mut empty_remote_with_bm = base_view();
        let mut rv = RemoteView::default();
        rv.bookmarks.insert(
            RefNameBuf::from("main"),
            RemoteRef {
                target: RefTarget::normal(sample_commit_id(0x33)),
                state: RemoteRefState::Tracked,
            },
        );
        empty_remote_with_bm
            .remote_views
            .insert(RemoteNameBuf::from(""), rv);
        assert!(matches!(
            view_to_proto(&empty_remote_with_bm),
            Err(OpStoreError::Other(_))
        ));

        // Empty remote name with an empty RemoteView.
        let mut empty_remote_empty_view = base_view();
        empty_remote_empty_view
            .remote_views
            .insert(RemoteNameBuf::from(""), RemoteView::default());
        assert!(matches!(
            view_to_proto(&empty_remote_empty_view),
            Err(OpStoreError::Other(_))
        ));

        // Empty remote bookmark name on a valid remote.
        let mut empty_remote_bm = base_view();
        let mut rv_empty_bm = RemoteView::default();
        rv_empty_bm.bookmarks.insert(
            RefNameBuf::from(""),
            RemoteRef {
                target: RefTarget::normal(sample_commit_id(0x44)),
                state: RemoteRefState::Tracked,
            },
        );
        empty_remote_bm
            .remote_views
            .insert(RemoteNameBuf::from("origin"), rv_empty_bm);
        assert!(matches!(
            view_to_proto(&empty_remote_bm),
            Err(OpStoreError::Other(_))
        ));
    }

    #[test]
    fn view_from_proto_rejects_malformed_and_empty_keys() {
        let valid_target = pb::RefTarget {
            removes: vec![],
            adds: vec![pb::RefTargetTerm {
                commit_id: vec![0xaa; crate::COMMIT_ID_LENGTH],
            }],
        };

        for bad_key in ["no-at", "@origin", "main@", "@"] {
            let mut remote_bookmarks = HashMap::new();
            remote_bookmarks.insert(
                bad_key.to_string(),
                pb::RemoteRef {
                    target: Some(valid_target.clone()),
                    is_tracked: true,
                },
            );
            let proto = pb::View {
                head_ids: vec![crate::ROOT_COMMIT_ID_BYTES.to_vec()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::new(),
                remote_bookmarks,
            };
            assert!(
                matches!(view_from_proto(proto), Err(OpStoreError::Other(_))),
                "malformed remote_bookmarks key {bad_key:?} must be rejected"
            );
        }

        // Empty workspace name in wc_commit_ids.
        let mut wc_commit_ids = HashMap::new();
        wc_commit_ids.insert(String::new(), crate::ROOT_COMMIT_ID_BYTES.to_vec());
        let proto_empty_ws = pb::View {
            head_ids: vec![crate::ROOT_COMMIT_ID_BYTES.to_vec()],
            wc_commit_ids,
            local_bookmarks: HashMap::new(),
            remote_bookmarks: HashMap::new(),
        };
        assert!(matches!(
            view_from_proto(proto_empty_ws),
            Err(OpStoreError::Other(_))
        ));

        // Empty local bookmark name in local_bookmarks.
        let mut local_bookmarks = HashMap::new();
        local_bookmarks.insert(String::new(), valid_target);
        let proto_empty_bm = pb::View {
            head_ids: vec![crate::ROOT_COMMIT_ID_BYTES.to_vec()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks,
            remote_bookmarks: HashMap::new(),
        };
        assert!(matches!(
            view_from_proto(proto_empty_bm),
            Err(OpStoreError::Other(_))
        ));
    }

    #[test]
    fn view_from_proto_validates_commit_ids_head_ids_and_ref_targets() {
        let valid_head = crate::ROOT_COMMIT_ID_BYTES.to_vec();
        let bad_id = vec![0xaa; crate::COMMIT_ID_LENGTH - 1];
        let absent_target = pb::RefTarget {
            removes: vec![],
            adds: vec![],
        };
        let valid_target = pb::RefTarget {
            removes: vec![],
            adds: vec![pb::RefTargetTerm {
                commit_id: vec![0xbb; crate::COMMIT_ID_LENGTH],
            }],
        };

        // Empty head_ids rejected.
        assert!(matches!(
            view_from_proto(pb::View {
                head_ids: vec![],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::new(),
                remote_bookmarks: HashMap::new(),
            }),
            Err(OpStoreError::Other(_))
        ));

        // Bad commit_id length in head_ids rejected.
        assert!(matches!(
            view_from_proto(pb::View {
                head_ids: vec![bad_id.clone()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::new(),
                remote_bookmarks: HashMap::new(),
            }),
            Err(OpStoreError::Other(_))
        ));

        // Bad commit_id length in wc_commit_ids rejected.
        let mut bad_wc = HashMap::new();
        bad_wc.insert("default".to_string(), bad_id.clone());
        assert!(matches!(
            view_from_proto(pb::View {
                head_ids: vec![valid_head.clone()],
                wc_commit_ids: bad_wc,
                local_bookmarks: HashMap::new(),
                remote_bookmarks: HashMap::new(),
            }),
            Err(OpStoreError::Other(_))
        ));

        // Bad commit_id length in RefTarget adds and removes rejected.
        for bad_target in [
            pb::RefTarget {
                removes: vec![],
                adds: vec![pb::RefTargetTerm {
                    commit_id: bad_id.clone(),
                }],
            },
            pb::RefTarget {
                removes: vec![pb::RefTargetTerm {
                    commit_id: bad_id.clone(),
                }],
                adds: vec![pb::RefTargetTerm {
                    commit_id: vec![0xbb; crate::COMMIT_ID_LENGTH],
                }],
            },
        ] {
            let mut local_bookmarks = HashMap::new();
            local_bookmarks.insert("main".to_string(), bad_target);
            assert!(matches!(
                view_from_proto(pb::View {
                    head_ids: vec![valid_head.clone()],
                    wc_commit_ids: HashMap::new(),
                    local_bookmarks,
                    remote_bookmarks: HashMap::new(),
                }),
                Err(OpStoreError::Other(_))
            ));
        }

        // Absent local bookmark target rejected (including canceling add+remove).
        for absent in [
            absent_target.clone(),
            pb::RefTarget {
                removes: vec![pb::RefTargetTerm {
                    commit_id: vec![0xcc; crate::COMMIT_ID_LENGTH],
                }],
                adds: vec![pb::RefTargetTerm {
                    commit_id: vec![0xcc; crate::COMMIT_ID_LENGTH],
                }],
            },
        ] {
            let mut local_bookmarks = HashMap::new();
            local_bookmarks.insert("main".to_string(), absent);
            assert!(matches!(
                view_from_proto(pb::View {
                    head_ids: vec![valid_head.clone()],
                    wc_commit_ids: HashMap::new(),
                    local_bookmarks,
                    remote_bookmarks: HashMap::new(),
                }),
                Err(OpStoreError::Other(_))
            ));
        }

        // Missing RemoteRef.target rejected even when tracked.
        let mut missing_remote_target = HashMap::new();
        missing_remote_target.insert(
            "main@origin".to_string(),
            pb::RemoteRef {
                target: None,
                is_tracked: true,
            },
        );
        assert!(matches!(
            view_from_proto(pb::View {
                head_ids: vec![valid_head.clone()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::new(),
                remote_bookmarks: missing_remote_target,
            }),
            Err(OpStoreError::Other(_))
        ));

        // Untracked absent remote bookmark rejected (both empty and self-canceling).
        let canceling_target = pb::RefTarget {
            removes: vec![pb::RefTargetTerm {
                commit_id: vec![0xcc; crate::COMMIT_ID_LENGTH],
            }],
            adds: vec![pb::RefTargetTerm {
                commit_id: vec![0xcc; crate::COMMIT_ID_LENGTH],
            }],
        };
        for absent in [absent_target.clone(), canceling_target.clone()] {
            let mut untracked_absent = HashMap::new();
            untracked_absent.insert(
                "feat@origin".to_string(),
                pb::RemoteRef {
                    target: Some(absent),
                    is_tracked: false,
                },
            );
            assert!(matches!(
                view_from_proto(pb::View {
                    head_ids: vec![valid_head.clone()],
                    wc_commit_ids: HashMap::new(),
                    local_bookmarks: HashMap::new(),
                    remote_bookmarks: untracked_absent,
                }),
                Err(OpStoreError::Other(_))
            ));
        }

        // Tracked absent remote bookmarks (both empty and self-canceling) decode as cleanly
        // absent without a spurious conflict.
        let mut tracked_absent = HashMap::new();
        tracked_absent.insert(
            "feat@origin".to_string(),
            pb::RemoteRef {
                target: Some(absent_target),
                is_tracked: true,
            },
        );
        tracked_absent.insert(
            "canceling@origin".to_string(),
            pb::RemoteRef {
                target: Some(canceling_target),
                is_tracked: true,
            },
        );
        tracked_absent.insert(
            "main@origin".to_string(),
            pb::RemoteRef {
                target: Some(valid_target),
                is_tracked: false,
            },
        );
        let decoded = view_from_proto(pb::View {
            head_ids: vec![valid_head],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: HashMap::new(),
            remote_bookmarks: tracked_absent,
        })
        .expect("tracked absent remote bookmark and valid untracked remote bookmark should decode");
        let origin = &decoded.remote_views[&RemoteNameBuf::from("origin")];
        assert_eq!(
            origin.bookmarks[&RefNameBuf::from("feat")].target,
            RefTarget::absent()
        );
        assert_eq!(
            origin.bookmarks[&RefNameBuf::from("feat")].state,
            RemoteRefState::Tracked
        );
        assert_eq!(
            origin.bookmarks[&RefNameBuf::from("canceling")].target,
            RefTarget::absent()
        );
        assert_eq!(
            origin.bookmarks[&RefNameBuf::from("canceling")].state,
            RemoteRefState::Tracked
        );
        assert!(!origin.bookmarks[&RefNameBuf::from("main")]
            .target
            .is_absent());
        assert_eq!(
            origin.bookmarks[&RefNameBuf::from("main")].state,
            RemoteRefState::New
        );
    }

    #[test]
    fn view_to_proto_validates_head_ids_commit_ids_and_absent_targets() {
        let bad_commit = CommitId::from_bytes(&[0xaa; crate::COMMIT_ID_LENGTH - 1]);
        let good_commit = sample_commit_id(0xbb);
        let canceling =
            RefTarget::from_legacy_form(vec![good_commit.clone()], vec![good_commit.clone()]);

        // Empty head_ids rejected.
        let mut empty_heads = base_view();
        empty_heads.head_ids.clear();
        assert!(matches!(
            view_to_proto(&empty_heads),
            Err(OpStoreError::Other(_))
        ));

        // Bad commit_id length in head_ids rejected.
        let mut bad_head = base_view();
        bad_head.head_ids.insert(bad_commit.clone());
        assert!(matches!(
            view_to_proto(&bad_head),
            Err(OpStoreError::Other(_))
        ));

        // Bad commit_id length in wc_commit_ids rejected.
        let mut bad_wc = base_view();
        bad_wc
            .wc_commit_ids
            .insert(WorkspaceNameBuf::from("default"), bad_commit.clone());
        assert!(matches!(
            view_to_proto(&bad_wc),
            Err(OpStoreError::Other(_))
        ));

        // Bad commit_id length, empty absent, and self-canceling local bookmarks rejected.
        for bad_target in [
            RefTarget::normal(bad_commit.clone()),
            RefTarget::absent(),
            canceling.clone(),
        ] {
            let mut v = base_view();
            v.local_bookmarks
                .insert(RefNameBuf::from("main"), bad_target);
            assert!(matches!(view_to_proto(&v), Err(OpStoreError::Other(_))));
        }

        // Bad commit_id length, untracked empty absent, and untracked self-canceling remote
        // bookmarks rejected.
        for bad_ref in [
            RemoteRef {
                target: RefTarget::normal(bad_commit),
                state: RemoteRefState::Tracked,
            },
            RemoteRef {
                target: RefTarget::absent(),
                state: RemoteRefState::New,
            },
            RemoteRef {
                target: canceling,
                state: RemoteRefState::New,
            },
        ] {
            let mut v = base_view();
            let mut rv = RemoteView::default();
            rv.bookmarks.insert(RefNameBuf::from("feat"), bad_ref);
            v.remote_views.insert(RemoteNameBuf::from("origin"), rv);
            assert!(matches!(view_to_proto(&v), Err(OpStoreError::Other(_))));
        }

        // Tracked absent remote bookmark is allowed.
        let mut tracked_absent = base_view();
        let mut rv = RemoteView::default();
        rv.bookmarks.insert(
            RefNameBuf::from("feat"),
            RemoteRef {
                target: RefTarget::absent(),
                state: RemoteRefState::Tracked,
            },
        );
        tracked_absent
            .remote_views
            .insert(RemoteNameBuf::from("origin"), rv);
        let proto =
            view_to_proto(&tracked_absent).expect("tracked absent remote bookmark must encode");
        assert!(proto.remote_bookmarks["feat@origin"].is_tracked);
    }
}
