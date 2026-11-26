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

//! Shared validation for `Commit.external_ids` map entries across client and server crates.
//!
//! # Cross-Process and RPC Boundaries
//! Enforces the `common/proto/backend.proto` `Commit.external_ids` wire contract: at most
//! [`MAX_EXTERNAL_IDS`] (16) entries per commit, lowercase ASCII `[a-z0-9._-]` keys of
//! `1..=MAX_EXTERNAL_ID_KEY_LEN` (64) bytes excluding `"."` and `".."`, and values of
//! `1..=MAX_EXTERNAL_ID_VALUE_LEN` (64) bytes (exact 20 bytes for `"git-sha1"` and exact
//! 32 bytes for `"git-sha256"`).

use std::collections::HashMap;

pub const MAX_EXTERNAL_IDS: usize = 16;
pub const MAX_EXTERNAL_ID_KEY_LEN: usize = 64;
pub const MAX_EXTERNAL_ID_VALUE_LEN: usize = 64;
pub const GIT_SHA1_ID_LENGTH: usize = 20;
pub const GIT_SHA256_ID_LENGTH: usize = 32;

/// Validates `Commit.external_ids` entries against the `backend.proto` wire contract.
pub fn validate_external_ids(external_ids: &HashMap<String, Vec<u8>>) -> Result<(), String> {
    if external_ids.len() > MAX_EXTERNAL_IDS {
        return Err(format!(
            "external_ids count ({}) exceeds maximum ({MAX_EXTERNAL_IDS})",
            external_ids.len()
        ));
    }
    for (key, value) in external_ids {
        if key.is_empty()
            || key.len() > MAX_EXTERNAL_ID_KEY_LEN
            || key == "."
            || key == ".."
            || !key.bytes().all(|b| {
                b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_' | b'.')
            })
        {
            return Err(format!(
                "invalid external_ids key {key:?} (must be 1..={MAX_EXTERNAL_ID_KEY_LEN} ASCII [a-z0-9._-] characters, excluding \".\" and \"..\")"
            ));
        }
        if value.is_empty() || value.len() > MAX_EXTERNAL_ID_VALUE_LEN {
            return Err(format!(
                "external_ids[{key:?}] must be 1..={MAX_EXTERNAL_ID_VALUE_LEN} bytes (got {} bytes)",
                value.len()
            ));
        }
        match key.as_str() {
            "git-sha1" if value.len() != GIT_SHA1_ID_LENGTH => {
                return Err(format!(
                    "external_ids['git-sha1'] must be {GIT_SHA1_ID_LENGTH} bytes (got {} bytes)",
                    value.len()
                ));
            }
            "git-sha256" if value.len() != GIT_SHA256_ID_LENGTH => {
                return Err(format!(
                    "external_ids['git-sha256'] must be {GIT_SHA256_ID_LENGTH} bytes (got {} bytes)",
                    value.len()
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_external_ids_accepts_valid_entries_up_to_limits() {
        let mut map = HashMap::new();
        map.insert("git-sha1".to_string(), vec![0xaa; GIT_SHA1_ID_LENGTH]);
        map.insert("git-sha256".to_string(), vec![0xbb; GIT_SHA256_ID_LENGTH]);
        map.insert("perforce-cl".to_string(), b"123456".to_vec());
        map.insert(
            "k".repeat(MAX_EXTERNAL_ID_KEY_LEN),
            vec![0x11; MAX_EXTERNAL_ID_VALUE_LEN],
        );
        for i in map.len()..MAX_EXTERNAL_IDS {
            map.insert(format!("custom.key_{i}-v1"), vec![0x22]);
        }
        assert_eq!(map.len(), MAX_EXTERNAL_IDS);
        assert!(validate_external_ids(&map).is_ok());
    }

    #[test]
    fn validate_external_ids_rejects_uppercase_oversized_and_excess_entries() {
        let overlong_key = "a".repeat(MAX_EXTERNAL_ID_KEY_LEN + 1);
        for (bad_key, bad_val) in [
            ("", vec![1]),
            (".", vec![1]),
            ("..", vec![1]),
            ("bad/key", vec![1]),
            ("bad key", vec![1]),
            ("bad\0key", vec![1]),
            ("café", vec![1]),
            ("GIT-SHA1", vec![1; 5]),
            ("Git-Sha256", vec![1; 5]),
            ("UpperKey", vec![1]),
            (overlong_key.as_str(), vec![1]),
            ("git-sha1", vec![0xaa; GIT_SHA1_ID_LENGTH - 1]),
            ("git-sha1", vec![0xaa; GIT_SHA1_ID_LENGTH + 1]),
            ("git-sha256", vec![0xbb; GIT_SHA256_ID_LENGTH - 1]),
            ("git-sha256", vec![0xbb; GIT_SHA256_ID_LENGTH + 1]),
            ("perforce-cl", vec![]),
            ("perforce-cl", vec![1; MAX_EXTERNAL_ID_VALUE_LEN + 1]),
        ] {
            let mut map = HashMap::new();
            map.insert(bad_key.to_string(), bad_val);
            assert!(
                validate_external_ids(&map).is_err(),
                "expected invalid external_ids key={bad_key:?} to be rejected"
            );
        }

        let mut too_many = HashMap::new();
        for i in 0..=MAX_EXTERNAL_IDS {
            too_many.insert(format!("k{i}"), vec![1]);
        }
        assert!(
            validate_external_ids(&too_many).is_err(),
            "17 external_ids entries must be rejected"
        );
    }
}
