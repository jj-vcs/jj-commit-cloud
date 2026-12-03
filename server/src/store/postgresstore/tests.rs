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

use super::codec::*;
use super::dsn::*;
use super::pool::*;
use super::schema::*;
use super::tls::*;
use super::*;
use deadpool_postgres::PoolError;
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::ServerCertVerifier;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{CertificateError, Error as RustlsError};
use std::path::Path;
use std::time::Duration;
use tokio_postgres::config::Host;
use tokio_postgres::error::SqlState;
#[test]
fn redact_postgres_url_masks_uri_and_dsn_passwords() {
    assert_eq!(
        redact_postgres_url("postgres://alice:s3cr3t@db.example.com:5432/jj?sslmode=require"),
        "postgres://alice:***@db.example.com:5432/jj?sslmode=require"
    );
    assert_eq!(
        redact_postgres_url("postgresql://alice:p@ss:word@127.0.0.1:5432/jj"),
        "postgresql://alice:***@127.0.0.1:5432/jj"
    );
    // Unencoded `/`, `?`, `#`, and `=` in passwords must still be redacted before logging.
    assert_eq!(
        redact_postgres_url(
            "postgres://alice:my/pass?foo=bar#baz@db.example.com:5432/jj?sslmode=require"
        ),
        "postgres://alice:***@db.example.com:5432/jj?sslmode=require"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice:5432/sec?k=v#h@db.example.com:5432/jj"),
        "postgres://alice:***@db.example.com:5432/jj"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice:p@ss/word@db.example.com:5432/jj"),
        "postgres://alice:***@db.example.com:5432/jj"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice@[::1]:5432/jj?password=top=secret==&sslmode=disable"),
        "postgres://alice@[::1]:5432/jj?password=***&sslmode=disable"
    );
    // `tokio-postgres` `UrlParser::parse_credentials` consumes up to `@`, making
    // `localhost:5432/jj?application_name=dev@laptop` syntactically indistinguishable from
    // `alice:5432/TOPSECRET?k=v@db.example.com`; fail closed by masking the `:` segment.
    assert_eq!(
        redact_postgres_url("postgres://localhost:5432/jj?application_name=dev@laptop"),
        "postgres://localhost:***@laptop"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice@localhost/jj"),
        "postgres://alice@localhost/jj"
    );
    // URIs with both a pre-query `:` and a query `@` fail closed across the `:`..`@` span
    // while still redacting `&password=` across the post-query tail.
    assert_eq!(
        redact_postgres_url(
            "postgres://alice:secret@db.example.com:5432/jj?application_name=team@corp/app&password=TOPSECRET"
        ),
        "postgres://alice:***@corp/app&password=***"
    );
    // Without a pre-query `@`, `tokio-postgres` consumes up to `@` as credentials; fail closed
    // while also masking `&password=` across the post-query tail.
    assert_eq!(
        redact_postgres_url(
            "postgres://db.example.com:5432/jj?application_name=team@corp/app&password=TOPSECRET"
        ),
        "postgres://db.example.com:***@corp/app&password=***"
    );
    assert_eq!(
        redact_postgres_url(
            "postgres://alice@db.example.com:5432/jj?%70assword=TOPSECRET&sslmode=require"
        ),
        "postgres://alice@db.example.com:5432/jj?%70assword=***&sslmode=require"
    );
    // Passwordless `user@host` with `?password=` and later query `@` must never skip query redaction.
    for (input, expected) in [
        (
            "postgres://alice@db.example.com?password=TOPSECRET&application_name=team@corp/app",
            "postgres://alice@db.example.com?password=***&application_name=team@corp/app",
        ),
        (
            "postgres://alice@db.example.com?password=TOPSECRET&application_name=team@corp:5432",
            "postgres://alice@db.example.com?password=***&application_name=team@corp:5432",
        ),
        (
            "postgres://alice@db.example.com?password=TOPSECRET&application_name=team@corp,b",
            "postgres://alice@db.example.com?password=***&application_name=team@corp,b",
        ),
        (
            "postgres://alice@db.example.com?password=TOPSECRET:123&application_name=team@corp/app",
            "postgres://alice@db.example.com?password=***:***@corp/app",
        ),
    ] {
        let out = redact_postgres_url(input);
        assert_eq!(out, expected);
        assert!(!out.contains("TOPSECRET"), "leaked secret in {out}");
    }
    // `?password=` values containing `@` (including paired with `?`, `=`, or `:`) must be
    // masked instead of exposing the post-`@` suffix.
    for (input, expected) in [
        (
            "postgres://alice:secret@db.example.com?password=my@TOPSECRET/foo",
            "postgres://alice:***",
        ),
        (
            "postgres://alice:secret@db.example.com?password=my@TOPSECRET:5432",
            "postgres://alice:***",
        ),
        (
            "postgres://alice:secret@db.example.com?password=my@TOPSECRET,xyz",
            "postgres://alice:***",
        ),
        (
            "postgres://alice:secret@db.example.com?password=my@TOPSECRET&sslmode=require",
            "postgres://alice:***&sslmode=require",
        ),
        (
            "postgres://alice@db.example.com:5432/jj?password=my?sec@TOPSECRET",
            "postgres://alice@db.example.com:***",
        ),
        (
            "postgres://alice@db.example.com:5432/jj?password=my?k=v@TOPSECRET",
            "postgres://alice@db.example.com:***",
        ),
        (
            "postgres://alice:pass@db.example.com/jj?password=my?sec@TOPSECRET",
            "postgres://alice:***",
        ),
        (
            "postgres://alice:pass@db.example.com/jj?password=my?sec@TOPSECRET&sslmode=require",
            "postgres://alice:***&sslmode=require",
        ),
        (
            "postgres://db.example.com/jj?foo=1&password=SEC1?x:SEC2@TOPSECRET",
            "postgres://db.example.com/jj?***&password=***:***",
        ),
        (
            "postgres://alice@db.example.com/jj?password=my?sec:1@TOPSECRET",
            "postgres://alice@db.example.com/jj?password=***:***",
        ),
        (
            "postgres://alice@db.example.com:5432/jj?sslpassword=my?sec@TOPSECRET&sslmode=require",
            "postgres://alice@db.example.com:***&sslmode=require",
        ),
        (
            "postgres://alice@db.example.com/jj?sslpassword=TOPSECRET&sslmode=require",
            "postgres://alice@db.example.com/jj?sslpassword=***&sslmode=require",
        ),
        (
            "postgres://alice@db.example.com/jj?password=my&TOPSECRET&aGVsbG8=&sslmode=require",
            "postgres://alice@db.example.com/jj?password=***&***&***&sslmode=require",
        ),
        (
            "postgres://alice@db.example.com:5432/jj?password=part1&part2@TOPSECRET&sslmode=require",
            "postgres://alice@db.example.com:***&sslmode=require",
        ),
        (
            "postgres://alice@db.example.com:5432/jj?password=part1&k=v@TOPSECRET&sslmode=require",
            "postgres://alice@db.example.com:***&sslmode=require",
        ),
        (
            "postgres://alice@db.example.com/jj?password=part1&part2:1@TOPSECRET",
            "postgres://alice@db.example.com/jj?password=***&***:***",
        ),
        (
            "postgres://alice:pass@db.example.com/jj?sslmode=require;password=my@TOPSECRET",
            "postgres://alice:***",
        ),
        (
            "postgres://alice:secret@db.example.com/jj?foo=1@password=TOPSECRET?sslmode=require",
            "postgres://alice:***@password=***?sslmode=require",
        ),
        (
            "postgres://alice:p@ss?a=1@password=TOPSECRET?sslmode=require",
            "postgres://alice:***@password=***?sslmode=require",
        ),
        (
            "postgres://db.example.com/jj?sslmode=require;password=TOPSECRET",
            "postgres://db.example.com/jj?sslmode=***",
        ),
        (
            "postgres://db.example.com/jj?sslmode=require?password=TOPSECRET",
            "postgres://db.example.com/jj?sslmode=***",
        ),
        (
            "postgres://db.example.com/jj?sslmode=require;%70assword=TOPSECRET",
            "postgres://db.example.com/jj?sslmode=***",
        ),
        (
            "postgres://db.example.com:5432/jj?password =my@TOPSECRET",
            "postgres://db.example.com:***",
        ),
        (
            "postgres://db.example.com:5432/jj?password%20=my@TOPSECRET",
            "postgres://db.example.com:***",
        ),
        (
            "postgres://db.example.com:5432/jj? password=my@TOPSECRET",
            "postgres://db.example.com:***",
        ),
        (
            "postgres://db.example.com:5432/jj?sslmode;password=my@TOPSECRET",
            "postgres://db.example.com:***",
        ),
        (
            "postgres://db.example.com:5432/jj?sslmode=require&;password=my@TOPSECRET",
            "postgres://db.example.com:***",
        ),
        (
            "postgres://db.example.com:5432/jj?password%3Dmy@TOPSECRET",
            "postgres://db.example.com:***",
        ),
        (
            "postgres://alice:secret@db.example.com/jj?foo=1@password%3DTOPSECRET",
            "postgres://alice:***@***",
        ),
        (
            "postgres://db.example.com:5432/jj?password=my#1@TOPSECRET:5432",
            "postgres://db.example.com:***",
        ),
        (
            "postgres://db.example.com:543200/jj?password=my@TOPSECRET",
            "postgres://db.example.com:***",
        ),
        (
            "postgres://db.example.com:543200/jj?application_name=team@corp&password=TOPSECRET",
            "postgres://db.example.com:***@corp&password=***",
        ),
    ] {
        let out = redact_postgres_url(input);
        assert_eq!(out, expected);
        assert!(
            !out.contains("TOPSECRET") && !out.contains("SEC1") && !out.contains("SEC2"),
            "leaked secret in {out}"
        );
    }
    // Special-character dbnames, IPv6 zone IDs, malformed ports/hosts, `[`-prefixed usernames,
    // email/IAM usernames containing `@`, `?` in usernames, and digit-prefixed or `@`-containing
    // passwords must always redact fail-closed.
    for input in [
        "postgres://alice:TOPSECRET@db.example.com:5432/proj#1",
        "postgres://alice:TOPSECRET@db.example.com:5432/app=prod",
        "postgres://alice:TOPSECRET@db.example.com:5432/a&b",
        "postgres://alice:TOPSECRET@[fe80::1%25eth0]:5432/jj",
        "postgres://alice:TOPSECRET@db.example.com:543200/jj",
        "postgres://alice:TOPSECRET@db.example.com:abc/jj",
        "postgres://alice:TOPSECRET@[::1:5432/jj",
        "postgres://alice:TOPSECRET@host1,/jj",
        "postgres://alice:TOPSECRET@db host/jj",
        "postgres://alice:TOPSECRET@",
        "postgres://alice:5432/TOPSECRET?k=v@db.example.com:5432/jj",
        "postgres://alice:5432?k=TOPSECRET@db.example.com:5432/jj",
        "postgres://alice:5432/TOPSECRET?k=v#h@db.example.com/jj",
        "postgres://alice:?k=TOPSECRET@db.example.com:5432/jj",
        "postgres://alice:5432/TOPSECRET?k=v@db.example.com",
        "postgres://alice:5432/TOPSECRET?password=foo@db.example.com:5432/jj",
        "postgres://alice:/TOPSECRET?password=foo@db.example.com:5432/jj",
        "postgres://alice:5432/TOPSECRET?k=v&password=foo@db.example.com:5432/jj?sslmode=require",
        "postgres://alice:5432/TOPSECRET?foo=bar@db.example.com:5432/proj&v=1",
        "postgres://alice:p@ss/TOPSECRET?a=b@db.example.com:5432/jj",
        "postgres://alice:p@ss:5432?a=TOPSECRET@db.example.com:5432/jj",
        "postgres://alice:p1@TOPSECRET?password=1@db.example.com:5432/jj",
        "postgres://alice:p1@TOPSECRET?foo=1@db.example.com:5432/jj&bar=2",
        "postgres://alice:TOPSECRET?a=1@db.example.com:5432/jj?password=my@QSECRET",
    ] {
        let out = redact_postgres_url(input);
        assert!(
            !out.contains("TOPSECRET")
                && !out.contains("QSECRET")
                && out.starts_with("postgres://alice:***"),
            "failed to redact {input:?} -> {out:?}"
        );
    }
    assert_eq!(
        redact_postgres_url("postgres://[alice]:TOPSECRET?foo=bar@db.example.com:5432/jj"),
        "postgres://[alice]:***@db.example.com:5432/jj"
    );
    // Email / Cloud SQL IAM usernames with unencoded `@` (and optional `?`) before `:password`.
    assert_eq!(
        redact_postgres_url("postgres://alice@proj.iam:TOPSECRET?foo=bar@db.example.com:5432/jj"),
        "postgres://alice@proj.iam:***@db.example.com:5432/jj"
    );
    assert_eq!(
        redact_postgres_url(
            "postgres://alice@proj.iam:TOPSECRET?foo=bar@db.example.com:5432/jj?sslmode=require"
        ),
        "postgres://alice@proj.iam:***@db.example.com:5432/jj?sslmode=require"
    );
    assert_eq!(
        redact_postgres_url(
            "postgres://alice@proj.iam:TOPSECRET?password=1@db.example.com:5432/jj"
        ),
        "postgres://alice@proj.iam:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice@proj?iam:TOPSECRET@db.example.com:5432/jj"),
        "postgres://alice@proj?***:***@db.example.com:5432/jj"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice@proj?iam=1:TOPSECRET@db.example.com:5432/jj"),
        "postgres://alice@proj?***:***@db.example.com:5432/jj"
    );
    // Truncated `@`-less `user:password` URIs (including `?` suffixes and non-IPv6 brackets)
    // fail closed through EOF while valid host:port and bracketed IPv6 literals stay intact.
    assert_eq!(
        redact_postgres_url("postgres://alice:TOPSECRET"),
        "postgres://alice:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice:TOP?SECRET"),
        "postgres://alice:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice:TOP?k=SECRET"),
        "postgres://alice:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice:TOP/PASS?k=SECRET"),
        "postgres://alice:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice:TOP/SECRET?sslmode=require"),
        "postgres://alice:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://[alice]:TOPSECRET/jj"),
        "postgres://[alice]:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://[alice:TOPSECRET]"),
        "postgres://[alice:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://[alice:TOPSECRET]foo"),
        "postgres://[alice:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://[::1]foo:TOPSECRET"),
        "postgres://[:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://[::1]foo:TOPSECRET/jj"),
        "postgres://[:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice:12345678"),
        "postgres://alice:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice:00012345"),
        "postgres://alice:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice:0000"),
        "postgres://alice:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice:0"),
        "postgres://alice:***"
    );
    // Truncated `@`-username and `@`-password URIs redact the post-`@` authority fail-closed.
    assert_eq!(
        redact_postgres_url("postgres://alice@proj.iam:TOPSECRET"),
        "postgres://alice@proj.iam:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice@proj.iam:00012345"),
        "postgres://alice@proj.iam:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice@proj.iam:TOP/PASS?sslmode=require"),
        "postgres://alice@proj.iam:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice@proj.iam:TOP?SECRET"),
        "postgres://alice@proj.iam:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice:p@ss:TOPSECRET"),
        "postgres://alice:***@ss:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice:p?1@ss:TOPSECRET"),
        "postgres://alice:***@ss:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice:p?1@ss:TOP/PASS?sslmode=require"),
        "postgres://alice:***@ss:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://[::1]:12345678"),
        "postgres://[::1]:***"
    );
    assert_eq!(
        redact_postgres_url("postgres://localhost:/mydb?sslmode=require"),
        "postgres://localhost:/mydb?sslmode=require"
    );
    assert_eq!(
        redact_postgres_url("postgres://[::1]:5432/jj?sslmode=require"),
        "postgres://[::1]:5432/jj?sslmode=require"
    );
    assert_eq!(
        redact_postgres_url("postgres://[fe80::1%25eth0]:5432/jj?sslmode=require"),
        "postgres://[fe80::1%25eth0]:5432/jj?sslmode=require"
    );
    assert_eq!(
        redact_postgres_url("postgres://host1:5432,host2:5433/jj?sslmode=require"),
        "postgres://host1:5432,host2:5433/jj?sslmode=require"
    );
    // Malformed libpq DSNs (bare tokens, Base64 `=`, unknown keys, doubled quotes,
    // unterminated quotes on unknown keys, empty values absorbing `password=`, mismatched
    // quotes spanning `password=`, and `sslpassword=`) fail closed while preserving valid
    // `options` and `dbname` values containing `=`.
    assert_eq!(
        redact_postgres_url("host=db.example.com options='-c search_path=public' dbname=app=prod"),
        "host=db.example.com options='-c search_path=public' dbname=app=prod"
    );
    assert_eq!(
        redact_postgres_url("host=db.example.com port= password=TOPSECRET dbname=jj"),
        "host=db.example.com port=*** dbname=jj"
    );
    assert_eq!(
        redact_postgres_url("host=db.example.com sslmode= password=TOPSECRET"),
        "host=db.example.com sslmode=***"
    );
    assert_eq!(
        redact_postgres_url(
            "host=db.example.com sslmode='require password=TOPSECRET sslrootcert='/etc/ca.pem'"
        ),
        "host=db.example.com sslmode=*** ***"
    );
    assert_eq!(
        redact_postgres_url(
            "host=db.example.com application_name='my app password=TOPSECRET dbname='jj'"
        ),
        "host=db.example.com application_name=*** ***"
    );
    assert_eq!(
        redact_postgres_url("host=db password=my TOPSECRET dbname=jj"),
        "host=db password=*** *** dbname=jj"
    );
    assert_eq!(
        redact_postgres_url("host=db password=my aGVsbG8= dbname=jj"),
        "host=db password=*** ***"
    );
    assert_eq!(
        redact_postgres_url("host=db password=my foo=TOPSECRET dbname=jj"),
        "host=db password=*** *** dbname=jj"
    );
    assert_eq!(
        redact_postgres_url("host=db password=my =TOPSECRET dbname=jj"),
        "host=db password=*** *** dbname=jj"
    );
    assert_eq!(
        redact_postgres_url("host=db password='my''TOP=SECRET' dbname=jj"),
        "host=db password=*** *** dbname=jj"
    );
    assert_eq!(
        redact_postgres_url("host=db password=my TOPSECRET='oops"),
        "host=db password=*** ***"
    );
    assert_eq!(
        redact_postgres_url("host=db sslpassword=TOPSECRET"),
        "host=db sslpassword=***"
    );
    // Unencoded `?` inside a username before `:password@host` (and `?password=` prefix safety).
    assert_eq!(
        redact_postgres_url("postgres://al?ice:TOPSECRET@db.example.com:5432/jj"),
        "postgres://al?***:***@db.example.com:5432/jj"
    );
    let q_pass_colon =
        redact_postgres_url("postgres://al?password=SECRET1:SECRET2@db.example.com:5432/jj");
    assert!(
        !q_pass_colon.contains("SECRET1") && !q_pass_colon.contains("SECRET2"),
        "leaked secret in {q_pass_colon}"
    );
    let host_pass_colon = redact_postgres_url(
        "postgres://db.example.com/jj?password=TOPSECRET:123&application_name=team@corp/app",
    );
    assert!(
        !host_pass_colon.contains("TOPSECRET"),
        "leaked secret in {host_pass_colon}"
    );
    // `#` is literal inside PostgreSQL URI query values (not a fragment delimiter).
    assert_eq!(
        redact_postgres_url(
            "postgres://db.example.com:5432/jj?password=my#TOPSECRET&sslmode=require"
        ),
        "postgres://db.example.com:5432/jj?password=***&sslmode=require"
    );
    assert_eq!(
        redact_postgres_url(
            "postgres://db.example.com:5432/jj?application_name=v1#rc1&password=TOPSECRET"
        ),
        "postgres://db.example.com:5432/jj?application_name=v1#rc1&password=***"
    );
    // Multi-host authorities and malformed passwords paired with query `@` parameters.
    assert_eq!(
        redact_postgres_url(
            "postgres://host1:5432,host2:5432/jj?application_name=team@corp&password=TOPSECRET"
        ),
        "postgres://host1:***@corp&password=***"
    );
    assert_eq!(
        redact_postgres_url(
            "postgres://alice:my/SECRET@db.example.com:5432/jj?application_name=team@corp&password=QUERYSECRET"
        ),
        "postgres://alice:***@corp&password=***"
    );
    assert_eq!(
        redact_postgres_url("postgres://alice:p@ss?a=b@db.example.com:5432/jj"),
        "postgres://alice:***@db.example.com:5432/jj"
    );
    let fail_closed_tail = redact_postgres_url(
        "postgres://alice:p@ss/word@db.example.com:5432/jj?application_name=team@corp",
    );
    assert!(
        !fail_closed_tail.contains("p@ss")
            && !fail_closed_tail.contains("word")
            && fail_closed_tail.starts_with("postgres://alice:***@"),
        "unexpected redaction: {fail_closed_tail}"
    );
    assert_eq!(
        redact_postgres_url("host=db\u{00A0}password=TOPSECRET sslmode=disable"),
        "host=db password=*** sslmode=disable"
    );
    // Unterminated single-quoted DSN value fails closed instead of leaking trailing `password=`.
    let unterminated = redact_postgres_url("application_name='my app password=TOPSECRET");
    assert!(!unterminated.contains("TOPSECRET"), "{unterminated}");
    assert_eq!(unterminated, "application_name=***");
    assert_eq!(
        redact_postgres_url("host=127.0.0.1 port=5432 user=jj password=my=secret=1 dbname=jjs"),
        "host=127.0.0.1 port=5432 user=jj password=*** dbname=jjs"
    );
    assert_eq!(
        redact_postgres_url("host=localhost password='my \\'quoted\\' pass' sslmode=disable"),
        "host=localhost password=*** sslmode=disable"
    );

    let cfg = PostgresConnectConfig {
        url: "postgres://alice:debug-secret/123?x=1@db.example.com:5432/jj".to_string(),
        ..Default::default()
    };
    let dbg = format!("{cfg:?}");
    assert!(!dbg.contains("debug-secret"), "Debug leaked secret: {dbg}");
    assert!(dbg.contains("alice:***@db.example.com:5432/jj"));
}

#[test]
fn parse_postgres_tls_options_handles_sslmode_and_strips_sslrootcert() {
    let parsed =
        parse_postgres_tls_options("postgres://u:p@127.0.0.1:5432/db?sslmode=disable").unwrap();
    assert_eq!(parsed.ssl_mode, ParsedSslMode::Disable);
    assert_eq!(parsed.ssl_root_cert, None);
    assert!(parsed.normalized_dsn.contains("sslmode=disable"));

    let parsed =
        parse_postgres_tls_options("postgres://u:p@db.internal:5432/db?sslmode=prefer").unwrap();
    assert_eq!(parsed.ssl_mode, ParsedSslMode::Prefer);
    assert!(parsed.normalized_dsn.contains("sslmode=prefer"));

    let parsed =
        parse_postgres_tls_options("postgres://u:p@db.internal:5432/db?sslmode=require").unwrap();
    assert_eq!(parsed.ssl_mode, ParsedSslMode::Require);
    assert!(parsed.normalized_dsn.contains("sslmode=require"));

    let parsed = parse_postgres_tls_options(
        "postgres://u:p@db.internal:5432/db?sslmode=verify-ca&sslrootcert=%2Fetc%2Fjj-server%2Fca.crt",
    )
    .unwrap();
    assert_eq!(parsed.ssl_mode, ParsedSslMode::VerifyCa);
    assert_eq!(
        parsed.ssl_root_cert.as_deref(),
        Some("/etc/jj-server/ca.crt")
    );
    assert!(parsed.normalized_dsn.contains("sslmode=require"));
    assert!(!parsed.normalized_dsn.contains("sslrootcert"));
    assert!(tokio_postgres::Config::from_str(&parsed.normalized_dsn).is_ok());

    let parsed =
        parse_postgres_tls_options("postgresql://u:p@db.internal:5432/db?sslrootcert=/etc/ca.pem")
            .unwrap();
    assert_eq!(parsed.ssl_mode, ParsedSslMode::Unspecified);
    assert_eq!(parsed.ssl_root_cert.as_deref(), Some("/etc/ca.pem"));
    assert_eq!(
        parsed.normalized_dsn,
        "postgresql://u:p@db.internal:5432/db"
    );
    assert!(tokio_postgres::Config::from_str(&parsed.normalized_dsn).is_ok());

    let parsed = parse_postgres_tls_options(
        "host=db.internal user=jj password=secret sslmode=verify-full sslrootcert='/etc/pg ca/root.crt'",
    )
    .unwrap();
    assert_eq!(parsed.ssl_mode, ParsedSslMode::VerifyFull);
    assert_eq!(parsed.ssl_root_cert.as_deref(), Some("/etc/pg ca/root.crt"));
    assert!(parsed.normalized_dsn.contains("sslmode=require"));
    assert!(!parsed.normalized_dsn.contains("sslrootcert"));
    assert!(tokio_postgres::Config::from_str(&parsed.normalized_dsn).is_ok());

    let err = parse_postgres_tls_options("postgres://u:supersecret@h/db?sslmode=bogus")
        .expect_err("unknown sslmode must fail");
    assert!(matches!(err, StoreError::InvalidArgument(_)));
    assert!(
        !err.to_string().contains("supersecret"),
        "error leaked password: {err}"
    );

    let err = parse_postgres_tls_options("postgres://u:supersecret@h/db?sslrootcert=")
        .expect_err("empty sslrootcert must fail");
    assert!(matches!(err, StoreError::InvalidArgument(_)));
    assert!(!err.to_string().contains("supersecret"));

    // Valid URIs with `@` and `/` inside query values (and percent-encoded query keys/values)
    // must match `tokio_postgres::Config::from_str` without dropping `sslmode` or `sslrootcert`.
    let parsed = parse_postgres_tls_options(
        "postgres://alice:secret@db.example.com:5432/jj?application_name=team@corp/app&sslmode=require",
    )
    .unwrap();
    assert_eq!(parsed.ssl_mode, ParsedSslMode::Require);
    assert_eq!(
        tokio_postgres::Config::from_str(&parsed.normalized_dsn)
            .unwrap()
            .get_ssl_mode(),
        PgSslMode::Require
    );

    let parsed = parse_postgres_tls_options(
        "postgres://alice:secret@db.example.com:5432/jj?user=sa@proj.iam&sslrootcert=/etc/ca.pem&sslmode=verify-full",
    )
    .unwrap();
    assert_eq!(parsed.ssl_mode, ParsedSslMode::VerifyFull);
    assert_eq!(parsed.ssl_root_cert.as_deref(), Some("/etc/ca.pem"));
    assert!(!parsed.normalized_dsn.contains("sslrootcert"));
    assert_eq!(
        tokio_postgres::Config::from_str(&parsed.normalized_dsn)
            .unwrap()
            .get_ssl_mode(),
        PgSslMode::Require
    );

    let parsed = parse_postgres_tls_options(
        "postgres://alice:secret@db.example.com:5432/jj?%73slmode=%72equire&%73slrootcert=%2Fetc%2Fca.pem",
    )
    .unwrap();
    assert_eq!(parsed.ssl_mode, ParsedSslMode::Require);
    assert_eq!(parsed.ssl_root_cert.as_deref(), Some("/etc/ca.pem"));
    assert_eq!(
        tokio_postgres::Config::from_str(&parsed.normalized_dsn)
            .unwrap()
            .get_ssl_mode(),
        PgSslMode::Require
    );

    // Unencoded `?` inside a password before `@` must not shadow the real query string.
    let parsed = parse_postgres_tls_options(
        "postgres://u:bad?sslmode=disable@db.internal:5432/db?sslmode=verify-full&sslrootcert=/etc/ca.pem",
    )
    .unwrap();
    assert_eq!(parsed.ssl_mode, ParsedSslMode::VerifyFull);
    assert_eq!(parsed.ssl_root_cert.as_deref(), Some("/etc/ca.pem"));
    assert!(parsed.normalized_dsn.ends_with("/db?sslmode=require"));

    // Uppercase DSN `SSLMODE` is normalized to lowercase for `tokio_postgres::Config::from_str`.
    let parsed = parse_postgres_tls_options("host=db.internal SSLMODE=require").unwrap();
    assert_eq!(parsed.ssl_mode, ParsedSslMode::Require);
    assert_eq!(parsed.normalized_dsn, "host=db.internal sslmode=require");
    assert_eq!(
        tokio_postgres::Config::from_str(&parsed.normalized_dsn)
            .unwrap()
            .get_ssl_mode(),
        PgSslMode::Require
    );

    // Unterminated single-quoted DSN tokens must fail closed without leaking trailing passwords.
    for bad_dsn in [
        "host=db.example.com sslmode='require password=TOPSECRET",
        "host=db.example.com sslmode=verify-ca sslrootcert='/etc/ca.pem password=TOPSECRET",
    ] {
        let err = parse_postgres_tls_options(bad_dsn)
            .expect_err("unterminated single-quoted DSN parameter must fail closed");
        assert!(matches!(err, StoreError::InvalidArgument(_)));
        let msg = err.to_string();
        assert!(
            !msg.contains("TOPSECRET"),
            "unterminated DSN error leaked secret for {bad_dsn:?}: {msg}"
        );
    }

    // Malformed URI smuggling `sslmode=TOPSECRET` inside an unencoded password must not echo it.
    let err = parse_postgres_tls_options(
        "postgres://alice:p@ss?sslmode=TOPSECRET@db.example.com:5432/jj",
    )
    .expect_err("invalid sslmode must fail");
    assert!(matches!(err, StoreError::InvalidArgument(_)));
    let msg = err.to_string();
    assert!(
        !msg.contains("TOPSECRET") && !msg.contains("topsecret"),
        "sslmode error echoed secret: {msg}"
    );
}

#[test]
fn resolve_tls_policy_matches_libpq_modes_and_unix_sockets() {
    let tcp_hosts = vec![Host::Tcp("db.example.com".to_string())];
    let redacted = "postgres://u:***@db.example.com/jj";
    assert_eq!(
        resolve_tls_policy(&tcp_hosts, ParsedSslMode::Disable, None, None, redacted).unwrap(),
        ResolvedTlsPolicy::NoTls
    );
    assert_eq!(
        resolve_tls_policy(&tcp_hosts, ParsedSslMode::Unspecified, None, None, redacted).unwrap(),
        ResolvedTlsPolicy::EncryptOnly {
            pg_ssl_mode: PgSslMode::Prefer,
        }
    );
    assert_eq!(
        resolve_tls_policy(&tcp_hosts, ParsedSslMode::Require, None, None, redacted).unwrap(),
        ResolvedTlsPolicy::EncryptOnly {
            pg_ssl_mode: PgSslMode::Require,
        }
    );
    assert_eq!(
        resolve_tls_policy(
            &tcp_hosts,
            ParsedSslMode::Require,
            None,
            Some("/etc/ca.crt"),
            redacted,
        )
        .unwrap(),
        ResolvedTlsPolicy::VerifyCa {
            pg_ssl_mode: PgSslMode::Require,
            ca_source: CaCertSource::UrlPemFile {
                path: PathBuf::from("/etc/ca.crt"),
                redacted_url: redacted.to_string(),
            },
        }
    );
    // Matching libpq 16+, `sslrootcert=system` is only accepted with `sslmode=verify-full`.
    for mode in [
        ParsedSslMode::Disable,
        ParsedSslMode::Unspecified,
        ParsedSslMode::Prefer,
        ParsedSslMode::Require,
        ParsedSslMode::VerifyCa,
    ] {
        assert!(matches!(
            resolve_tls_policy(&tcp_hosts, mode, None, Some("system"), redacted),
            Err(StoreError::InvalidArgument(_))
        ));
    }
    assert_eq!(
        resolve_tls_policy(
            &tcp_hosts,
            ParsedSslMode::VerifyCa,
            Some(Path::new("/override/ca.pem")),
            Some("/url/ca.pem"),
            redacted,
        )
        .unwrap(),
        ResolvedTlsPolicy::VerifyCa {
            pg_ssl_mode: PgSslMode::Require,
            ca_source: CaCertSource::CliPemFile(PathBuf::from("/override/ca.pem")),
        }
    );
    assert_eq!(
        resolve_tls_policy(
            &tcp_hosts,
            ParsedSslMode::VerifyFull,
            None,
            Some("system"),
            redacted,
        )
        .unwrap(),
        ResolvedTlsPolicy::VerifyFull {
            ca_source: CaCertSource::SystemRoots,
        }
    );

    #[cfg(unix)]
    {
        let unix_hosts = vec![Host::Unix(PathBuf::from("/var/run/postgresql"))];
        for mode in [
            ParsedSslMode::Disable,
            ParsedSslMode::Unspecified,
            ParsedSslMode::Prefer,
        ] {
            assert_eq!(
                resolve_tls_policy(&unix_hosts, mode, None, None, redacted).unwrap(),
                ResolvedTlsPolicy::NoTls
            );
        }
        for mode in [
            ParsedSslMode::Require,
            ParsedSslMode::VerifyCa,
            ParsedSslMode::VerifyFull,
        ] {
            assert!(matches!(
                resolve_tls_policy(&unix_hosts, mode, None, None, redacted),
                Err(StoreError::InvalidArgument(_))
            ));
        }
        assert!(matches!(
            resolve_tls_policy(
                &unix_hosts,
                ParsedSslMode::Disable,
                None,
                Some("system"),
                redacted,
            ),
            Err(StoreError::InvalidArgument(_))
        ));

        // Mixed Unix + TCP host lists fail fast on explicit TLS-required modes while keeping
        // `disable` and opportunistic `unspecified`/`prefer` valid.
        let mixed_hosts = vec![
            Host::Unix(PathBuf::from("/var/run/postgresql")),
            Host::Tcp("db.example.com".to_string()),
        ];
        let mixed_hosts_rev = vec![
            Host::Tcp("db.example.com".to_string()),
            Host::Unix(PathBuf::from("/var/run/postgresql")),
        ];
        for hosts in [&mixed_hosts, &mixed_hosts_rev] {
            assert_eq!(
                resolve_tls_policy(hosts, ParsedSslMode::Disable, None, None, redacted).unwrap(),
                ResolvedTlsPolicy::NoTls
            );
            for mode in [ParsedSslMode::Unspecified, ParsedSslMode::Prefer] {
                assert_eq!(
                    resolve_tls_policy(hosts, mode, None, None, redacted).unwrap(),
                    ResolvedTlsPolicy::EncryptOnly {
                        pg_ssl_mode: PgSslMode::Prefer,
                    }
                );
            }
            for mode in [
                ParsedSslMode::Require,
                ParsedSslMode::VerifyCa,
                ParsedSslMode::VerifyFull,
            ] {
                assert!(
                    matches!(
                        resolve_tls_policy(hosts, mode, None, None, redacted),
                        Err(StoreError::InvalidArgument(_))
                    ),
                    "mixed Unix+TCP hosts with {mode:?} must fail fast"
                );
            }
        }
    }

    // URL-embedded `sslrootcert` (without CLI `--postgres-ca-cert`) preserves libpq `prefer`
    // semantics when `sslmode` is omitted or `prefer`.
    for mode in [ParsedSslMode::Unspecified, ParsedSslMode::Prefer] {
        let policy =
            resolve_tls_policy(&tcp_hosts, mode, None, Some("/etc/ca.crt"), redacted).unwrap();
        assert_eq!(
            policy,
            ResolvedTlsPolicy::VerifyCa {
                pg_ssl_mode: PgSslMode::Prefer,
                ca_source: CaCertSource::UrlPemFile {
                    path: PathBuf::from("/etc/ca.crt"),
                    redacted_url: redacted.to_string(),
                },
            }
        );
        assert_eq!(policy.pg_ssl_mode(), PgSslMode::Prefer);
    }
}

#[test]
fn resolve_tls_policy_fails_closed_when_cli_ca_cert_flag_is_set() {
    let tcp_hosts = vec![Host::Tcp("db.example.com".to_string())];
    let redacted = "postgres://u:***@db.example.com/jj";
    let cli_ca = Path::new("/etc/jj-server/pg-ca.pem");
    let expected_source = CaCertSource::CliPemFile(cli_ca.to_path_buf());

    // Unspecified sslmode + --postgres-ca-cert enforces TLS (`PgSslMode::Require`) and full
    // hostname verification (`VerifyFull`), overriding any URL `sslrootcert`.
    for url_root_cert in [None, Some("/url/ca.pem"), Some("system")] {
        let policy = resolve_tls_policy(
            &tcp_hosts,
            ParsedSslMode::Unspecified,
            Some(cli_ca),
            url_root_cert,
            redacted,
        )
        .unwrap();
        assert_eq!(
            policy,
            ResolvedTlsPolicy::VerifyFull {
                ca_source: expected_source.clone(),
            }
        );
        assert_eq!(policy.pg_ssl_mode(), PgSslMode::Require);
    }

    // Explicit `verify-full` enforces TLS + hostname verification with the CLI CA.
    let verify_full = resolve_tls_policy(
        &tcp_hosts,
        ParsedSslMode::VerifyFull,
        Some(cli_ca),
        Some("system"),
        redacted,
    )
    .unwrap();
    assert_eq!(
        verify_full,
        ResolvedTlsPolicy::VerifyFull {
            ca_source: expected_source.clone(),
        }
    );
    assert_eq!(verify_full.pg_ssl_mode(), PgSslMode::Require);

    // Explicit `verify-ca` and `require` enforce TLS (`PgSslMode::Require`) and verify the
    // server certificate chain against the CLI CA without silently dropping it.
    for mode in [ParsedSslMode::VerifyCa, ParsedSslMode::Require] {
        let policy = resolve_tls_policy(
            &tcp_hosts,
            mode,
            Some(cli_ca),
            Some("/url/ca.pem"),
            redacted,
        )
        .unwrap();
        assert_eq!(
            policy,
            ResolvedTlsPolicy::VerifyCa {
                pg_ssl_mode: PgSslMode::Require,
                ca_source: expected_source.clone(),
            }
        );
        assert_eq!(policy.pg_ssl_mode(), PgSslMode::Require);
    }

    // Contradictory `disable` and `prefer` modes fail closed with InvalidArgument.
    let disable_err = resolve_tls_policy(
        &tcp_hosts,
        ParsedSslMode::Disable,
        Some(cli_ca),
        None,
        redacted,
    )
    .unwrap_err();
    assert!(matches!(disable_err, StoreError::InvalidArgument(_)));
    assert!(
        disable_err.to_string().contains("--postgres-ca-cert")
            && disable_err.to_string().contains("sslmode=disable"),
        "unexpected disable error: {disable_err}"
    );

    let prefer_err = resolve_tls_policy(
        &tcp_hosts,
        ParsedSslMode::Prefer,
        Some(cli_ca),
        None,
        redacted,
    )
    .unwrap_err();
    assert!(matches!(prefer_err, StoreError::InvalidArgument(_)));
    assert!(
        prefer_err.to_string().contains("--postgres-ca-cert")
            && prefer_err.to_string().contains("sslmode=prefer"),
        "unexpected prefer error: {prefer_err}"
    );

    // All-Unix and mixed Unix+TCP host lists fail closed across every sslmode when
    // `--postgres-ca-cert` is explicitly set.
    #[cfg(unix)]
    {
        let unix_hosts = vec![Host::Unix(PathBuf::from("/var/run/postgresql"))];
        let mixed_hosts = vec![
            Host::Tcp("db.example.com".to_string()),
            Host::Unix(PathBuf::from("/var/run/postgresql")),
        ];
        for hosts in [&unix_hosts, &mixed_hosts] {
            for mode in [
                ParsedSslMode::Unspecified,
                ParsedSslMode::Disable,
                ParsedSslMode::Prefer,
                ParsedSslMode::Require,
                ParsedSslMode::VerifyCa,
                ParsedSslMode::VerifyFull,
            ] {
                let err =
                    resolve_tls_policy(hosts, mode, Some(cli_ca), None, redacted).unwrap_err();
                assert!(
                    matches!(err, StoreError::InvalidArgument(_)),
                    "mode {mode:?} on Unix socket with --postgres-ca-cert must fail closed: {err:?}"
                );
                assert!(
                    err.to_string().contains("--postgres-ca-cert")
                        && err.to_string().contains("Unix-domain socket"),
                    "unexpected Unix socket error for {mode:?}: {err}"
                );
            }
        }
    }
}

#[test]
fn pool_timeouts_are_bounded_and_map_to_unavailable() {
    let timeouts = default_pool_timeouts();
    assert_eq!(timeouts.wait, Some(POOL_WAIT_TIMEOUT));
    assert_eq!(timeouts.create, Some(POOL_CREATE_TIMEOUT));
    assert_eq!(timeouts.recycle, Some(POOL_RECYCLE_TIMEOUT));

    assert!(SESSION_TIMEOUTS_SQL.contains("SET statement_timeout = '60s';"));
    assert!(SESSION_TIMEOUTS_SQL.contains("SET lock_timeout = '10s';"));
    assert!(SESSION_TIMEOUTS_SQL.contains("SET idle_in_transaction_session_timeout = '30s';"));
    assert!(SESSION_TIMEOUTS_SQL.contains("SET default_transaction_isolation = 'read committed';"));

    // Verify `session_timeouts_post_create_hook` attaches cleanly to a deadpool builder.
    let pg_cfg = tokio_postgres::Config::from_str("postgres://localhost/jj").unwrap();
    let manager = Manager::from_config(
        pg_cfg,
        NoTls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        },
    );
    let pool = Pool::builder(manager)
        .max_size(2)
        .timeouts(default_pool_timeouts())
        .post_create(session_timeouts_post_create_hook())
        .runtime(Runtime::Tokio1)
        .build();
    assert!(
        pool.is_ok(),
        "pool builder with post_create hook must succeed"
    );

    for kind in [
        deadpool_postgres::TimeoutType::Wait,
        deadpool_postgres::TimeoutType::Create,
        deadpool_postgres::TimeoutType::Recycle,
    ] {
        let mapped = map_pool_err(PoolError::Timeout(kind));
        assert!(
            matches!(mapped, StoreError::Unavailable(_)),
            "expected PoolError::Timeout({kind:?}) -> Unavailable, got {mapped:?}"
        );
    }
    let hook_msg_err = map_pool_err(PoolError::PostCreateHook(
        deadpool_postgres::HookError::message("timed out configuring PostgreSQL session timeouts"),
    ));
    assert!(
        matches!(
            hook_msg_err,
            StoreError::Unavailable(ref msg) if msg.contains("timed out configuring PostgreSQL session timeouts")
        ),
        "expected PostCreateHook message error -> Unavailable, got {hook_msg_err:?}"
    );
    let hook_ctx_err = map_pool_err_with_context(
        PoolError::PostCreateHook(deadpool_postgres::HookError::message(
            "timed out configuring PostgreSQL session timeouts",
        )),
        "connecting to PostgreSQL",
    );
    assert!(
        matches!(
            hook_ctx_err,
            StoreError::Unavailable(ref msg)
                if msg.contains("connecting to PostgreSQL")
                    && msg.contains("timed out configuring PostgreSQL session timeouts")
        ),
        "expected PostCreateHook context error -> Unavailable, got {hook_ctx_err:?}"
    );
}

#[test]
fn commit_watermark_encode_decode_round_trips_and_rejects_invalid() {
    let cluster_a = 7_612_345_678_901_234_567u64;
    let cluster_b = cluster_a ^ 1;

    for xid in [0u64, 1, 42, i64::MAX as u64, u64::MAX] {
        let encoded = encode_commit_watermark(cluster_a, xid);
        assert_eq!(encoded.len(), 20);
        assert_eq!(&encoded[..4], COMMIT_WATERMARK_PREFIX);
        assert_eq!(
            decode_commit_sync_cursor(&encoded, cluster_a).unwrap(),
            CommitSyncCursor::Watermark(xid)
        );
        let mismatch = decode_commit_sync_cursor(&encoded, cluster_b)
            .expect_err("watermark from different cluster must be rejected");
        assert!(
            matches!(mismatch, StoreError::InvalidArgument(ref msg) if msg.contains("different database cluster")),
            "expected cluster-mismatch InvalidArgument, got {mismatch:?}"
        );
    }

    let cid = vec![0xab; 20];
    let page_cursor = encode_commit_sync_cursor(cluster_a, 100, u64::MAX, &cid);
    assert_eq!(page_cursor.len(), 4 + 8 + 8 + 8 + 20);
    assert_eq!(&page_cursor[..4], COMMIT_PAGE_CURSOR_PREFIX);
    assert_eq!(
        decode_commit_sync_cursor(&page_cursor, cluster_a).unwrap(),
        CommitSyncCursor::Page {
            resume_xmin: 100,
            after_xid: u64::MAX,
            after_commit_id: cid,
        }
    );
    let page_mismatch = decode_commit_sync_cursor(&page_cursor, cluster_b)
        .expect_err("page cursor from different cluster must be rejected");
    assert!(
        matches!(page_mismatch, StoreError::InvalidArgument(ref msg) if msg.contains("different database cluster")),
        "expected cluster-mismatch InvalidArgument for page cursor, got {page_mismatch:?}"
    );

    // `pg_control_system().system_identifier` parses signed `bigint` (including negative post-2038
    // values) and unsigned 64-bit values consistently while rejecting malformed text.
    assert_eq!(
        parse_pg_system_identifier("7612345678901234567").unwrap(),
        7_612_345_678_901_234_567u64
    );
    assert_eq!(parse_pg_system_identifier("-1").unwrap(), u64::MAX);
    assert_eq!(
        parse_pg_system_identifier("18446744073709551615").unwrap(),
        u64::MAX
    );
    assert!(matches!(
        parse_pg_system_identifier("not-a-cluster-id"),
        Err(StoreError::Corruption(_))
    ));

    assert_eq!(parse_pg_xid8("0", "test").unwrap(), 0);
    assert_eq!(
        parse_pg_xid8("18446744073709551615", "test").unwrap(),
        u64::MAX
    );
    assert!(matches!(
        parse_pg_xid8("-1", "test"),
        Err(StoreError::Corruption(_))
    ));
    assert!(matches!(
        parse_pg_xid8("not-an-xid", "test"),
        Err(StoreError::Corruption(_))
    ));

    // Legacy bare 8-byte watermarks, legacy v1 (`0x01`) cursors, truncated/oversized tokens, and
    // unknown prefixes must all return `InvalidArgument` so callers restart full sync.
    let mut legacy_v1_cursor = vec![0x01u8];
    legacy_v1_cursor.extend_from_slice(&100u64.to_be_bytes());
    legacy_v1_cursor.extend_from_slice(&200u64.to_be_bytes());
    legacy_v1_cursor.extend_from_slice(&[0xcd; 20]);

    let mut wrong_prefix_wm = encode_commit_watermark(cluster_a, 42);
    wrong_prefix_wm[..4].copy_from_slice(b"pg1:");

    let mut empty_id_page = Vec::new();
    empty_id_page.extend_from_slice(COMMIT_PAGE_CURSOR_PREFIX);
    empty_id_page.extend_from_slice(&cluster_a.to_be_bytes());
    empty_id_page.extend_from_slice(&100u64.to_be_bytes());
    empty_id_page.extend_from_slice(&200u64.to_be_bytes());

    let mut oversized_page = empty_id_page.clone();
    oversized_page.extend_from_slice(&[0xef; 65]);

    for bad in [
        Vec::new(),
        42u64.to_be_bytes().to_vec(), // bare unversioned 8-byte watermark
        legacy_v1_cursor,
        wrong_prefix_wm,
        vec![0u8; 7],
        vec![0u8; 19],
        vec![0u8; 21],
        empty_id_page,
        oversized_page,
    ] {
        assert!(
            matches!(
                decode_commit_sync_cursor(&bad, cluster_a),
                Err(StoreError::InvalidArgument(_))
            ),
            "expected InvalidArgument for token {bad:?} (len {})",
            bad.len()
        );
    }

    // Snapshot xmax upper-bound validation accepts steady-state `since == xmax` (idle cluster)
    // and valid page cursors (`resume_xmin <= xmax`, `after_xid < xmax`), while rejecting any
    // token ahead of the current snapshot (e.g. after PITR xid rewind or cluster swap).
    let xmax = 1_000u64;
    assert!(validate_commit_sync_cursor_snapshot(&CommitSyncCursor::Watermark(0), xmax).is_ok());
    assert!(
        validate_commit_sync_cursor_snapshot(&CommitSyncCursor::Watermark(xmax - 1), xmax).is_ok()
    );
    assert!(validate_commit_sync_cursor_snapshot(&CommitSyncCursor::Watermark(xmax), xmax).is_ok());
    for future_xid in [xmax + 1, u64::MAX] {
        let err =
            validate_commit_sync_cursor_snapshot(&CommitSyncCursor::Watermark(future_xid), xmax)
                .expect_err("watermark ahead of snapshot xmax must fail");
        assert!(
            matches!(err, StoreError::InvalidArgument(ref msg) if msg.contains("ahead of current cluster snapshot")),
            "expected future-xid InvalidArgument for {future_xid}, got {err:?}"
        );
    }

    let valid_page = CommitSyncCursor::Page {
        resume_xmin: xmax,
        after_xid: xmax - 1,
        after_commit_id: vec![0xaa; 20],
    };
    assert!(validate_commit_sync_cursor_snapshot(&valid_page, xmax).is_ok());

    for bad_page in [
        CommitSyncCursor::Page {
            resume_xmin: xmax + 1,
            after_xid: xmax - 1,
            after_commit_id: vec![0xaa; 20],
        },
        CommitSyncCursor::Page {
            resume_xmin: xmax - 1,
            after_xid: xmax,
            after_commit_id: vec![0xaa; 20],
        },
        CommitSyncCursor::Page {
            resume_xmin: xmax,
            after_xid: xmax + 1,
            after_commit_id: vec![0xaa; 20],
        },
    ] {
        let err = validate_commit_sync_cursor_snapshot(&bad_page, xmax)
            .expect_err("page cursor ahead of snapshot xmax must fail");
        assert!(
            matches!(err, StoreError::InvalidArgument(ref msg) if msg.contains("ahead of current cluster snapshot")),
            "expected future-xid InvalidArgument for {bad_page:?}, got {err:?}"
        );
    }
}

#[test]
fn retryable_sqlstate_detects_serialization_and_deadlock_only() {
    use std::sync::Mutex;
    use tracing_subscriber::layer::SubscriberExt as _;

    #[derive(Clone, Default)]
    struct BufferWriter(Arc<Mutex<Vec<u8>>>);
    struct GuardWriter(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for GuardWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufferWriter {
        type Writer = GuardWriter;
        fn make_writer(&'a self) -> Self::Writer {
            GuardWriter(Arc::clone(&self.0))
        }
    }

    assert!(is_retryable_sqlstate(&SqlState::T_R_SERIALIZATION_FAILURE));
    assert!(is_retryable_sqlstate(&SqlState::T_R_DEADLOCK_DETECTED));
    assert!(!is_retryable_sqlstate(&SqlState::UNIQUE_VIOLATION));
    assert!(!is_retryable_sqlstate(&SqlState::FOREIGN_KEY_VIOLATION));
    assert!(!is_retryable_sqlstate(&SqlState::INVALID_PASSWORD));
    assert!(!is_retryable_sqlstate(&SqlState::QUERY_CANCELED));

    // Session timeout SQLSTATEs (`statement_timeout`, `lock_timeout`,
    // `idle_in_transaction_session_timeout`) must map to retryable `StoreError::Unavailable`,
    // never `StoreError::Backend` (`INTERNAL`).
    for code in [
        SqlState::QUERY_CANCELED,
        SqlState::LOCK_NOT_AVAILABLE,
        SqlState::IDLE_IN_TRANSACTION_SESSION_TIMEOUT,
        SqlState::T_R_SERIALIZATION_FAILURE,
        SqlState::T_R_DEADLOCK_DETECTED,
    ] {
        let mapped = map_sqlstate(&code, format!("pg error {}", code.code()))
            .expect("SQLSTATE must map explicitly");
        assert!(
            matches!(mapped, StoreError::Unavailable(_)),
            "expected SQLSTATE {} -> Unavailable, got {mapped:?}",
            code.code()
        );
        assert_eq!(tonic::Status::from(mapped).code(), tonic::Code::Unavailable);
    }

    // Backend PostgreSQL authentication and privilege SQLSTATEs (`28xxx`, `42501`) must log
    // server-side and return generic `StoreError::Backend` (`Code::Internal`), never
    // `Unauthenticated` or `PermissionDenied` and never leaking raw PG role/table details.
    for (code, raw_detail) in [
        (
            SqlState::INVALID_PASSWORD,
            "password authentication failed for user \"jj_internal_svc\"",
        ),
        (
            SqlState::INVALID_AUTHORIZATION_SPECIFICATION,
            "no pg_hba.conf entry for host \"10.0.0.42\", user \"jj_internal_svc\"",
        ),
        (
            SqlState::INSUFFICIENT_PRIVILEGE,
            "permission denied for table commits (role jj_internal_svc)",
        ),
    ] {
        let buf = BufferWriter::default();
        let subscriber = tracing_subscriber::registry().with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(buf.clone()),
        );
        let mapped = tracing::subscriber::with_default(subscriber, || {
            map_sqlstate(&code, raw_detail.to_string())
        })
        .expect("auth/privilege SQLSTATE must map explicitly");
        let logs = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        assert!(
            matches!(mapped, StoreError::Backend(_)),
            "expected SQLSTATE {} -> Backend, got {mapped:?}",
            code.code()
        );
        let status = tonic::Status::from(mapped.clone());
        assert_eq!(
            status.code(),
            tonic::Code::Internal,
            "SQLSTATE {} must map to INTERNAL, never UNAUTHENTICATED/PERMISSION_DENIED",
            code.code()
        );
        let client_msg = format!("{mapped} {}", status.message());
        assert!(
            !client_msg.contains("jj_internal_svc")
                && !client_msg.contains("pg_hba.conf")
                && !client_msg.contains("table commits"),
            "SQLSTATE {} leaked raw PG detail to client: {client_msg}",
            code.code()
        );
        assert!(
            logs.contains(code.code())
                && logs.contains("jj_internal_svc")
                && logs.contains("PostgreSQL backend authentication/authorization failure"),
            "SQLSTATE {} must be logged server-side, got logs:\n{logs}",
            code.code()
        );
    }

    assert!(matches!(
        map_sqlstate(&SqlState::TOO_MANY_CONNECTIONS, "busy".to_string()),
        Some(StoreError::ResourceExhausted(_))
    ));
    let invalid_arg = map_sqlstate(
        &SqlState::INVALID_TEXT_REPRESENTATION,
        "invalid input syntax for type bytea: \"secret\"".to_string(),
    )
    .expect("INVALID_TEXT_REPRESENTATION must map explicitly");
    assert!(matches!(invalid_arg, StoreError::InvalidArgument(_)));
    assert!(
        !invalid_arg.to_string().contains("secret"),
        "InvalidArgument must redact raw PostgreSQL error details: {invalid_arg}"
    );
    assert!(map_sqlstate(&SqlState::UNIQUE_VIOLATION, "dup".to_string()).is_none());
}

#[test]
fn is_healthy_pg_sqlstate_evicts_stale_statement_and_connection_errors() {
    for evict in [
        SqlState::INVALID_SQL_STATEMENT_NAME,
        SqlState::FEATURE_NOT_SUPPORTED,
        SqlState::DUPLICATE_PSTATEMENT,
        SqlState::INVALID_BINARY_REPRESENTATION,
        SqlState::PROTOCOL_VIOLATION,
        SqlState::CONNECTION_EXCEPTION,
        SqlState::CONNECTION_FAILURE,
    ] {
        assert!(
            !is_healthy_pg_sqlstate(&evict),
            "expected SQLSTATE {} to trigger pool eviction",
            evict.code()
        );
    }
    for healthy in [
        SqlState::UNIQUE_VIOLATION,
        SqlState::FOREIGN_KEY_VIOLATION,
        SqlState::T_R_SERIALIZATION_FAILURE,
        SqlState::T_R_DEADLOCK_DETECTED,
    ] {
        assert!(
            is_healthy_pg_sqlstate(&healthy),
            "expected SQLSTATE {} to keep pooled connection",
            healthy.code()
        );
    }
}

#[test]
fn pg_statement_timeout_ms_clamps_submillisecond_and_upper_bounds() {
    assert_eq!(pg_statement_timeout_ms(Duration::from_nanos(1)), 1);
    assert_eq!(pg_statement_timeout_ms(Duration::from_micros(999)), 1);
    assert_eq!(pg_statement_timeout_ms(Duration::from_millis(1)), 1);
    assert_eq!(pg_statement_timeout_ms(Duration::from_millis(2500)), 2500);
    assert_eq!(
        pg_statement_timeout_ms(Duration::from_secs(60 * 60 * 24 * 365)),
        i32::MAX as u64
    );
}

#[test]
fn should_tighten_statement_timeout_skips_near_session_default() {
    let threshold = SESSION_STATEMENT_TIMEOUT - STATEMENT_TIMEOUT_SLACK;
    assert!(should_tighten_statement_timeout(Duration::ZERO));
    assert!(should_tighten_statement_timeout(Duration::from_millis(1)));
    assert!(should_tighten_statement_timeout(
        threshold - Duration::from_millis(1)
    ));
    assert!(!should_tighten_statement_timeout(threshold));
    assert!(!should_tighten_statement_timeout(
        SESSION_STATEMENT_TIMEOUT - Duration::from_millis(10)
    ));
    assert!(!should_tighten_statement_timeout(SESSION_STATEMENT_TIMEOUT));
    assert!(!should_tighten_statement_timeout(
        SESSION_STATEMENT_TIMEOUT + Duration::from_secs(30)
    ));
    assert!(!should_tighten_statement_timeout(Duration::MAX));
}

#[test]
fn classify_query_canceled_distinguishes_rpc_deadline_from_session_timeout_and_operator_cancel() {
    // Session default 60s `statement_timeout` without an expired RPC deadline or tightened local
    // RPC timeout stays retryable `Unavailable`.
    assert!(matches!(
        classify_query_canceled(
            "canceling statement due to statement timeout".into(),
            false,
            false
        ),
        StoreError::Unavailable(_)
    ));
    // A tightened per-tx RPC `SET LOCAL statement_timeout` firing just ahead of the client timer
    // maps to `DeadlineExceeded`.
    assert!(matches!(
        classify_query_canceled(
            "canceling statement due to statement timeout".into(),
            false,
            true
        ),
        StoreError::DeadlineExceeded(_)
    ));
    // Any `QUERY_CANCELED` once the caller's RPC deadline has expired maps to `DeadlineExceeded`.
    assert!(matches!(
        classify_query_canceled(
            "canceling statement due to user request".into(),
            true,
            false
        ),
        StoreError::DeadlineExceeded(_)
    ));
    // An operator cancel while the RPC deadline is absent or still active stays `Unavailable`.
    assert!(matches!(
        classify_query_canceled(
            "canceling statement due to user request".into(),
            false,
            true
        ),
        StoreError::Unavailable(_)
    ));
    assert!(matches!(
        classify_query_canceled(
            "canceling statement due to user request".into(),
            false,
            false
        ),
        StoreError::Unavailable(_)
    ));
}

#[test]
fn postgres_schema_ddl_has_required_tables_collation_cascade_and_xid8_watermarks() {
    for needle in [
        "CREATE TABLE IF NOT EXISTS projects",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_projects_name",
        "CREATE TABLE IF NOT EXISTS repositories",
        "CREATE TABLE IF NOT EXISTS op_heads",
        "CREATE TABLE IF NOT EXISTS commits",
        "commit_xid xid8 NOT NULL DEFAULT pg_current_xact_id()",
        "CREATE INDEX IF NOT EXISTS commits_by_xid",
        "ON commits (project_id, commit_xid, commit_id)",
        "CREATE TABLE IF NOT EXISTS trees",
        "CREATE TABLE IF NOT EXISTS tree_entries",
        "name TEXT COLLATE \"C\" NOT NULL",
        "CREATE TABLE IF NOT EXISTS symlinks",
        "CREATE TABLE IF NOT EXISTS blobs",
        "CREATE TABLE IF NOT EXISTS project_blobs",
        "CREATE TABLE IF NOT EXISTS views",
        "CREATE TABLE IF NOT EXISTS operations",
        "CREATE TABLE IF NOT EXISTS workspaces",
        "\"user\" TEXT NOT NULL",
        "workspace_name TEXT COLLATE \"C\" NOT NULL",
        "PRIMARY KEY (repo_id, workspace_name)",
        "ON DELETE CASCADE",
    ] {
        assert!(
            POSTGRES_SCHEMA.contains(needle),
            "postgres_schema.sql missing expected DDL fragment: {needle}"
        );
    }

    for forbidden in [
        "commit_seq",
        "commits_by_change_id",
        "commits_by_seq",
        "DROP COLUMN",
        "ADD COLUMN",
    ] {
        assert!(
            !POSTGRES_SCHEMA.contains(forbidden),
            "postgres_schema.sql must not contain unreleased legacy migration fragment: {forbidden}"
        );
    }
}

#[test]
fn unverified_non_loopback_tls_warning_flags_remote_unverified_and_keeps_loopback_silent() {
    let verify_ca_require = ResolvedTlsPolicy::VerifyCa {
        pg_ssl_mode: PgSslMode::Require,
        ca_source: CaCertSource::SystemRoots,
    };
    let verify_ca_prefer = ResolvedTlsPolicy::VerifyCa {
        pg_ssl_mode: PgSslMode::Prefer,
        ca_source: CaCertSource::UrlPemFile {
            path: PathBuf::from("/etc/ca.pem"),
            redacted_url: "postgres://alice:***@db.example.com/jj".to_string(),
        },
    };
    let verify_full = ResolvedTlsPolicy::VerifyFull {
        ca_source: CaCertSource::SystemRoots,
    };
    let unverified_policies = [
        ResolvedTlsPolicy::NoTls,
        ResolvedTlsPolicy::EncryptOnly {
            pg_ssl_mode: PgSslMode::Prefer,
        },
        ResolvedTlsPolicy::EncryptOnly {
            pg_ssl_mode: PgSslMode::Require,
        },
    ];

    for remote_host in [
        "db.example.com",
        "10.0.0.42",
        "2001:db8::1",
        "[2001:db8::1]",
    ] {
        let hosts = vec![Host::Tcp(remote_host.to_string())];
        for policy in &unverified_policies {
            let msg = unverified_non_loopback_tls_warning(&hosts, &[], policy)
                .unwrap_or_else(|| panic!("expected warning for {remote_host} with {policy:?}"));
            assert!(
                msg.contains("sslmode=verify-full") && msg.contains("--postgres-ca-cert"),
                "warning should advise sslmode=verify-full and --postgres-ca-cert: {msg}"
            );
        }
        let prefer_ca_msg = unverified_non_loopback_tls_warning(&hosts, &[], &verify_ca_prefer)
            .unwrap_or_else(|| {
                panic!("expected plaintext-downgrade warning for VerifyCa+Prefer on {remote_host}")
            });
        assert!(
            prefer_ca_msg.contains("plaintext downgrade")
                && prefer_ca_msg.contains("sslmode=verify-full")
                && prefer_ca_msg.contains("sslmode=verify-ca"),
            "VerifyCa+Prefer warning should explain plaintext downgrade and advise verify-full/verify-ca: {prefer_ca_msg}"
        );
        assert!(
            unverified_non_loopback_tls_warning(&hosts, &[], &verify_ca_require).is_none(),
            "VerifyCa+Require on {remote_host} must stay silent"
        );
        assert!(
            unverified_non_loopback_tls_warning(&hosts, &[], &verify_full).is_none(),
            "VerifyFull on {remote_host} must stay silent"
        );
    }

    for loopback_host in [
        "localhost",
        "LOCALHOST",
        "localhost.",
        "pg.localhost",
        "127.0.0.1",
        "127.0.0.2",
        "::1",
        "[::1]",
        "::ffff:127.0.0.1",
    ] {
        let hosts = vec![Host::Tcp(loopback_host.to_string())];
        for policy in unverified_policies
            .iter()
            .chain(std::iter::once(&verify_ca_prefer))
        {
            assert!(
                unverified_non_loopback_tls_warning(&hosts, &[], policy).is_none(),
                "loopback host {loopback_host} with {policy:?} must stay silent"
            );
        }
    }

    // `hostaddr` takes precedence over `host` in `tokio-postgres`.
    let remote_ip: std::net::IpAddr = "10.0.0.42".parse().unwrap();
    let loopback_ip: std::net::IpAddr = "127.0.0.1".parse().unwrap();
    let v6_loopback_mapped: std::net::IpAddr = "::ffff:127.0.0.1".parse().unwrap();

    let hostaddr_only_cfg =
        tokio_postgres::Config::from_str("hostaddr=10.0.0.42 dbname=jj").unwrap();
    assert!(
        unverified_non_loopback_tls_warning(
            hostaddr_only_cfg.get_hosts(),
            hostaddr_only_cfg.get_hostaddrs(),
            &ResolvedTlsPolicy::NoTls,
        )
        .is_some(),
        "hostaddr=10.0.0.42 without host must warn"
    );

    let localhost_remote_addr_cfg =
        tokio_postgres::Config::from_str("host=localhost hostaddr=10.0.0.42 dbname=jj").unwrap();
    assert!(
        unverified_non_loopback_tls_warning(
            localhost_remote_addr_cfg.get_hosts(),
            localhost_remote_addr_cfg.get_hostaddrs(),
            &ResolvedTlsPolicy::EncryptOnly {
                pg_ssl_mode: PgSslMode::Prefer,
            },
        )
        .is_some(),
        "host=localhost hostaddr=10.0.0.42 dials 10.0.0.42 and must warn"
    );

    let remote_host_loopback_addr_cfg =
        tokio_postgres::Config::from_str("host=db.example.com hostaddr=127.0.0.1 dbname=jj")
            .unwrap();
    assert!(
        unverified_non_loopback_tls_warning(
            remote_host_loopback_addr_cfg.get_hosts(),
            remote_host_loopback_addr_cfg.get_hostaddrs(),
            &ResolvedTlsPolicy::NoTls,
        )
        .is_none(),
        "host=db.example.com hostaddr=127.0.0.1 dials 127.0.0.1 and must stay silent"
    );
    assert!(
        unverified_non_loopback_tls_warning(
            &[Host::Tcp("db.example.com".to_string())],
            &[v6_loopback_mapped],
            &ResolvedTlsPolicy::NoTls,
        )
        .is_none(),
        "IPv4-mapped loopback hostaddr must stay silent"
    );
    assert!(
        unverified_non_loopback_tls_warning(
            &[
                Host::Tcp("db1.example.com".to_string()),
                Host::Tcp("db2.example.com".to_string()),
            ],
            &[loopback_ip],
            &ResolvedTlsPolicy::NoTls,
        )
        .is_some(),
        "extra host without corresponding loopback hostaddr must still warn"
    );
    assert!(
        unverified_non_loopback_tls_warning(
            &[Host::Tcp("localhost".to_string())],
            &[remote_ip],
            &verify_ca_prefer,
        )
        .is_some()
    );

    // Mixed loopback + remote host list still warns on unverified/plaintext policies.
    let mixed_remote = vec![
        Host::Tcp("127.0.0.1".to_string()),
        Host::Tcp("db.example.com".to_string()),
    ];
    for policy in &unverified_policies {
        assert!(
            unverified_non_loopback_tls_warning(&mixed_remote, &[], policy).is_some(),
            "mixed loopback+remote hosts with {policy:?} must warn"
        );
    }

    #[cfg(unix)]
    {
        let unix_only = vec![Host::Unix(PathBuf::from("/var/run/postgresql"))];
        let unix_and_loopback = vec![
            Host::Unix(PathBuf::from("/var/run/postgresql")),
            Host::Tcp("localhost".to_string()),
        ];
        let unix_and_remote = vec![
            Host::Unix(PathBuf::from("/var/run/postgresql")),
            Host::Tcp("db.example.com".to_string()),
        ];
        for policy in &unverified_policies {
            assert!(unverified_non_loopback_tls_warning(&unix_only, &[], policy).is_none());
            assert!(unverified_non_loopback_tls_warning(&unix_and_loopback, &[], policy).is_none());
            assert!(unverified_non_loopback_tls_warning(&unix_and_remote, &[], policy).is_some());
        }
    }
}

#[test]
fn postgres_url_has_password_detects_uri_and_dsn_credentials() {
    for with_pw in [
        "postgres://alice:secret@db.example.com:5432/jj",
        "postgresql://alice:p@ss@127.0.0.1:5432/jj",
        "postgres://alice:my/pass?k=v@db.example.com:5432/jj",
        "postgres://alice:?secret@db.example.com:5432/jj",
        "postgres://alice:1234?secret@db.example.com:5432/jj",
        "postgres://alice:1234/pass?k=v@db.example.com:5432/jj",
        "postgres://alice:1234?secret@db.example.com:5432/jj?sslpassword=foo",
        "postgres://alice:?secret@db.example.com:5432/jj?unknown_param=1",
        "postgres://alice@db.example.com:5432/jj?password=secret&sslmode=require",
        "postgres://alice@db.example.com:5432/jj?%70assword=secret",
        "postgres://alice@db.example.com:5432/jj?sslpassword=secret",
        "postgres://db.example.com/jj?sslpassword=my@secret&sslmode=require",
        "host=db.example.com user=alice password=secret dbname=jj",
        "host=db.example.com user=alice PASSWORD='my secret' dbname=jj",
        "host=db.example.com user=alice sslpassword=secret dbname=jj",
    ] {
        assert!(
            postgres_url_has_password(with_pw),
            "expected password detection for {with_pw:?}"
        );
    }

    for without_pw in [
        "postgres://localhost/jj",
        "postgres://alice@db.example.com:5432/jj?sslmode=verify-full",
        "postgres://alice@db.example.com:5432/jj?application_name=team@corp",
        "postgres://alice:@db.example.com:5432/jj",
        "postgres://[::1]:5432/jj?password=",
        "host=127.0.0.1  port=5432  user=alice dbname=password_db",
        "host=/var/run/postgresql user=alice dbname=jj",
    ] {
        assert!(
            !postgres_url_has_password(without_pw),
            "unexpected password detection for {without_pw:?}"
        );
    }
}

#[tokio::test]
async fn postgres_metadata_store_contract_suite() {
    let require_pg = std::env::var("JJ_SERVER_REQUIRE_POSTGRES")
        .ok()
        .is_some_and(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "yes" | "YES"));
    let url = std::env::var("POSTGRES_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            std::env::var("DATABASE_URL")
                .ok()
                .filter(|s| !s.trim().is_empty())
        });
    let Some(url) = url else {
        if require_pg {
            panic!(
                "postgres_metadata_store_contract_suite: JJ_SERVER_REQUIRE_POSTGRES is set, \
                 but neither POSTGRES_URL nor DATABASE_URL is configured"
            );
        }
        return;
    };
    let cfg = PostgresConnectConfig {
        url,
        max_conns: 16,
        auto_migrate: true,
        ..Default::default()
    };
    let store = match PostgresMetadataStore::connect(&cfg).await {
        Ok(store) => Arc::new(store),
        Err(err) if require_pg => panic!(
            "postgres_metadata_store_contract_suite: JJ_SERVER_REQUIRE_POSTGRES is set, \
             but PostgreSQL connect failed: {err}"
        ),
        Err(err) => {
            eprintln!("skipping postgres_metadata_store_contract_suite: {err}");
            return;
        }
    };
    crate::store::tests::run_metadata_store_contract_tests(store).await;
}

#[tokio::test]
async fn connect_rejects_empty_url_and_zero_max_conns() {
    let err = PostgresMetadataStore::connect(&PostgresConnectConfig {
        url: "   ".to_string(),
        ..Default::default()
    })
    .await
    .err()
    .expect("empty url must fail");
    assert!(matches!(err, StoreError::InvalidArgument(_)));

    let err = PostgresMetadataStore::connect(&PostgresConnectConfig {
        url: "postgres://u:secret@127.0.0.1:5432/db?sslmode=disable".to_string(),
        max_conns: 0,
        ..Default::default()
    })
    .await
    .err()
    .expect("zero max_conns must fail");
    assert!(matches!(err, StoreError::InvalidArgument(_)));

    // Fail closed before dialing when `sslrootcert=system` is paired with non-verify-full.
    let err = PostgresMetadataStore::connect(&PostgresConnectConfig {
        url: "postgres://u:supersecret@127.0.0.1:5432/db?sslmode=require&sslrootcert=system"
            .to_string(),
        ..Default::default()
    })
    .await
    .err()
    .expect("sslrootcert=system with sslmode=require must fail closed");
    assert!(matches!(err, StoreError::InvalidArgument(_)));
    assert!(!err.to_string().contains("supersecret"));

    // Malformed DSNs and password-smuggling URIs must fail closed before dialing and never
    // echo secret bytes via TLS, CA-file, or `tokio-postgres` option-name errors.
    for bad_url in [
        "host=db.example.com sslmode='require password=TOPSECRET",
        "host=db.example.com sslmode=verify-ca sslrootcert='/etc/ca.pem password=TOPSECRET",
        "host=db.example.com port= password=TOPSECRET dbname=jj",
        "host=db.example.com sslmode= password=TOPSECRET",
        "host=db.example.com sslrootcert= password=TOPSECRET",
        "host=db.example.com sslmode='require password=TOPSECRET sslrootcert='/etc/ca.pem'",
        "host=db.example.com application_name='my app password=TOPSECRET dbname='jj'",
        "host=db.example.com password=my TOPSECRET dbname=jj",
        "host=db.example.com password=my aGVsbG8= dbname=jj",
        "host=db.example.com password=my foo=TOPSECRET dbname=jj",
        "host=db.example.com password=my =TOPSECRET dbname=jj",
        "host=db.example.com password='my''TOP=SECRET' dbname=jj",
        "host=db.example.com password=my TOPSECRET='oops",
        "host=db.example.com sslpassword=TOPSECRET",
        "postgres://alice:TOPSECRET",
        "postgres://alice:12345678",
        "postgres://alice@proj.iam:TOPSECRET",
        "postgres://alice@proj.iam:TOP/PASS?sslmode=require",
        "postgres://alice@proj.iam:TOP?SECRET",
        "postgres://alice:p@ss:TOPSECRET",
        "postgres://alice:p?1@ss:TOPSECRET",
        "postgres://alice:p?1@ss:TOP/PASS?sslmode=require",
        "postgres://[::1]:12345678",
        "postgres://[::1]foo:TOPSECRET",
        "postgres://[::1]foo:TOPSECRET/jj",
        "postgres://alice:TOP?SECRET",
        "postgres://alice:TOP?k=TOPSECRET",
        "postgres://alice:TOP/PASS?k=TOPSECRET",
        "postgres://[alice:TOPSECRET]foo",
        "postgres://db.example.com/jj?sslmode=require;password=TOPSECRET",
        "postgres://db.example.com/jj?sslmode=require?password=TOPSECRET",
        "postgres://db.example.com/jj?sslmode=require;%70assword=TOPSECRET",
        "postgres://alice@db.example.com/jj?password=my&TOPSECRET",
        "postgres://alice@db.example.com/jj?password=my&aGVsbG8=",
        "postgres://alice@db.example.com/jj?sslpassword=TOPSECRET",
        "postgres://alice@db.example.com:5432/jj?password=part1&part2@TOPSECRET&sslmode=require",
        "postgres://alice@db.example.com:5432/jj?password=part1&k=v@TOPSECRET&sslmode=require",
        "postgres://alice@db.example.com/jj?password=part1&part2:1@TOPSECRET",
        "postgres://alice:secret@db.example.com/jj?foo=1@password=TOPSECRET?sslmode=require",
        "postgres://alice:p@ss?a=1@password=TOPSECRET?sslmode=require",
        "postgres://alice:secret@db.example.com/jj?foo=1@password%3DTOPSECRET",
        "postgres://alice@proj.iam:TOPSECRET?foo=bar@db.example.com:5432/jj",
        "postgres://alice@proj?iam:TOPSECRET@db.example.com:5432/jj",
        "postgres://alice:p@ss?sslmode=TOPSECRET@db.example.com:5432/jj",
        "postgres://alice:p@ss?sslrootcert=TOPSECRET&application_name=x@db.example.com:5432/jj",
        "postgres://alice:p@ss?TOPSECRET=1@db.example.com:5432/jj",
    ] {
        let err = PostgresMetadataStore::connect(&PostgresConnectConfig {
            url: bad_url.to_string(),
            ..Default::default()
        })
        .await
        .err()
        .unwrap_or_else(|| panic!("expected InvalidArgument for {bad_url:?}"));
        assert!(
            matches!(err, StoreError::InvalidArgument(_)),
            "expected InvalidArgument for {bad_url:?}, got {err:?}"
        );
        let msg = err.to_string();
        assert!(
            !msg.contains("TOPSECRET")
                && !msg.contains("topsecret")
                && !msg.contains("aGVsbG8=")
                && !msg.contains("TOP=SECRET")
                && !msg.contains("12345678")
                && !msg.contains("SECRET"),
            "connect() error leaked secret for {bad_url:?}: {msg}"
        );
    }

    // `tokio-postgres` parses these malformed URIs as a non-routable host (splitting at `@` or
    // accepting `[...]` as a host literal) and fails at dial time; verify every returned error
    // still masks `TOPSECRET`.
    for dial_fail_url in [
        "postgres://[alice:TOPSECRET]",
        "postgres://alice:00012345",
        "postgres://alice@proj.iam:00012345",
        "postgres://db.example.com:5432/jj?password =my@TOPSECRET",
        "postgres://db.example.com:5432/jj?password%20=my@TOPSECRET",
        "postgres://db.example.com:5432/jj? password=my@TOPSECRET",
        "postgres://db.example.com:5432/jj?sslmode;password=my@TOPSECRET",
        "postgres://db.example.com:5432/jj?sslmode=require&;password=my@TOPSECRET",
        "postgres://db.example.com:5432/jj?password%3Dmy@TOPSECRET",
    ] {
        let err = PostgresMetadataStore::connect(&PostgresConnectConfig {
            url: dial_fail_url.to_string(),
            ..Default::default()
        })
        .await
        .err()
        .unwrap_or_else(|| panic!("expected connect failure for {dial_fail_url:?}"));
        let msg = err.to_string();
        assert!(
            !msg.contains("TOPSECRET") && !msg.contains("topsecret") && !msg.contains("00012345"),
            "connect() error leaked secret for {dial_fail_url:?}: {msg}"
        );
    }
}

#[tokio::test]
async fn connect_with_cli_ca_cert_fails_closed_on_contradictory_modes_and_plaintext_downgrade() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpListener;

    // Public self-signed test CA certificate (no private key).
    const TEST_CA_PEM: &str = "\
-----BEGIN CERTIFICATE-----\n\
MIIBmzCCAUGgAwIBAgIUIy0ZlRPAHq+b7l5bOv7v2fKcfZkwCgYIKoZIzj0EAwIw\n\
IjEgMB4GA1UEAwwXamotY29tbWl0LWNsb3VkLXRlc3QtY2EwIBcNMjYxMTI3MTkz\n\
MjA2WhgPMjEyNjExMDMxOTMyMDZaMCIxIDAeBgNVBAMMF2pqLWNvbW1pdC1jbG91\n\
ZC10ZXN0LWNhMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEnv4YRR/jNty2+QNz\n\
JWqWTgskMP6xINVQidiYlny7FddpzmApMXWlynY0o084cLAwTjwxUhUTq51q7CAI\n\
vSFsbaNTMFEwHQYDVR0OBBYEFEiXCYbPOSgN/TeTdtXMXHUC1GftMB8GA1UdIwQY\n\
MBaAFEiXCYbPOSgN/TeTdtXMXHUC1GftMA8GA1UdEwEB/wQFMAMBAf8wCgYIKoZI\n\
zj0EAwIDSAAwRQIhAKKb3QrZHXKt9tdKXELc2ESuS6P8YsmwDEyv8EjL5NiqAiAv\n\
KmRXZ3BBBzL15PrE6TZgYTht9uk9HeMu9tAlQxjLrw==\n\
-----END CERTIFICATE-----\n";

    let dir = tempfile::tempdir().unwrap();
    let ca_path = dir.path().join("test-ca.pem");
    std::fs::write(&ca_path, TEST_CA_PEM).unwrap();

    // Contradictory sslmodes fail closed before dialing and never echo credentials.
    for bad_url in [
        "postgres://alice:TOPSECRET@127.0.0.1:5432/jj?sslmode=disable",
        "postgres://alice:TOPSECRET@127.0.0.1:5432/jj?sslmode=prefer",
    ] {
        let err = PostgresMetadataStore::connect(&PostgresConnectConfig {
            url: bad_url.to_string(),
            ca_cert: Some(ca_path.clone()),
            ..Default::default()
        })
        .await
        .err()
        .unwrap_or_else(|| panic!("expected InvalidArgument for {bad_url}"));
        assert!(
            matches!(err, StoreError::InvalidArgument(_)),
            "expected InvalidArgument for {bad_url}, got {err:?}"
        );
        assert!(!err.to_string().contains("TOPSECRET"));
    }

    #[cfg(unix)]
    {
        for bad_unix_dsn in [
            "host=/var/run/postgresql user=alice password=TOPSECRET dbname=jj",
            "host=/var/run/postgresql,127.0.0.1 user=alice password=TOPSECRET dbname=jj",
        ] {
            let err = PostgresMetadataStore::connect(&PostgresConnectConfig {
                url: bad_unix_dsn.to_string(),
                ca_cert: Some(ca_path.clone()),
                ..Default::default()
            })
            .await
            .err()
            .expect("Unix socket with --postgres-ca-cert must fail closed");
            assert!(matches!(err, StoreError::InvalidArgument(_)));
            assert!(!err.to_string().contains("TOPSECRET"));
        }

        let mixed_tls_err = PostgresMetadataStore::connect(&PostgresConnectConfig {
            url: "host=/var/run/postgresql,127.0.0.1 user=alice password=TOPSECRET dbname=jj sslmode=require"
                .to_string(),
            ..Default::default()
        })
        .await
        .err()
        .expect("mixed Unix+TCP DSN with sslmode=require must fail closed");
        assert!(matches!(mixed_tls_err, StoreError::InvalidArgument(_)));
        assert!(!mixed_tls_err.to_string().contains("TOPSECRET"));
    }

    // Wire-level downgrade test: a server replying `'N'` to PostgreSQL `SSLRequest` must cause
    // `connect()` with `ca_cert` and omitted `sslmode` to abort immediately without sending a
    // plaintext `StartupMessage`.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mock_server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut ssl_req = [0u8; 8];
        stream.read_exact(&mut ssl_req).await.unwrap();
        assert_eq!(
            ssl_req,
            [0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f],
            "client must initiate PostgreSQL SSLRequest"
        );
        stream.write_all(b"N").await.unwrap();
        stream.flush().await.unwrap();
        let mut extra = [0u8; 16];
        let n = stream.read(&mut extra).await.unwrap_or(0);
        assert_eq!(
            n, 0,
            "client with --postgres-ca-cert must not send plaintext StartupMessage after SSL refusal"
        );
    });

    let err = PostgresMetadataStore::connect(&PostgresConnectConfig {
        url: format!("postgres://alice:TOPSECRET@{addr}/jj"),
        ca_cert: Some(ca_path),
        ..Default::default()
    })
    .await
    .err()
    .expect("plaintext downgrade must be rejected when --postgres-ca-cert is set");
    assert!(
        !err.to_string().contains("TOPSECRET"),
        "downgrade error leaked password: {err}"
    );
    mock_server.await.unwrap();
}

#[test]
fn direct_ssl_negotiation_sets_postgresql_alpn_on_rustls_client_configs() {
    const TEST_CA_PEM: &str = "\
-----BEGIN CERTIFICATE-----\n\
MIIBmzCCAUGgAwIBAgIUIy0ZlRPAHq+b7l5bOv7v2fKcfZkwCgYIKoZIzj0EAwIw\n\
IjEgMB4GA1UEAwwXamotY29tbWl0LWNsb3VkLXRlc3QtY2EwIBcNMjYxMTI3MTkz\n\
MjA2WhgPMjEyNjExMDMxOTMyMDZaMCIxIDAeBgNVBAMMF2pqLWNvbW1pdC1jbG91\n\
ZC10ZXN0LWNhMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEnv4YRR/jNty2+QNz\n\
JWqWTgskMP6xINVQidiYlny7FddpzmApMXWlynY0o084cLAwTjwxUhUTq51q7CAI\n\
vSFsbaNTMFEwHQYDVR0OBBYEFEiXCYbPOSgN/TeTdtXMXHUC1GftMB8GA1UdIwQY\n\
MBaAFEiXCYbPOSgN/TeTdtXMXHUC1GftMA8GA1UdEwEB/wQFMAMBAf8wCgYIKoZI\n\
zj0EAwIDSAAwRQIhAKKb3QrZHXKt9tdKXELc2ESuS6P8YsmwDEyv8EjL5NiqAiAv\n\
KmRXZ3BBBzL15PrE6TZgYTht9uk9HeMu9tAlQxjLrw==\n\
-----END CERTIFICATE-----\n";

    let dir = tempfile::tempdir().unwrap();
    let ca_path = dir.path().join("alpn-ca.pem");
    std::fs::write(&ca_path, TEST_CA_PEM).unwrap();
    let ca_source = CaCertSource::CliPemFile(ca_path);

    // Verify URI and DSN parsing preserve `sslnegotiation=direct` vs default `postgres`.
    for (url, expected_direct) in [
        (
            "postgres://alice@db.example.com/jj?sslmode=require&sslnegotiation=direct",
            true,
        ),
        (
            "host=db.example.com user=alice dbname=jj sslmode=verify-full sslnegotiation=direct",
            true,
        ),
        ("postgres://alice@db.example.com/jj?sslmode=require", false),
        (
            "postgres://alice@db.example.com/jj?sslmode=require&sslnegotiation=postgres",
            false,
        ),
    ] {
        let parsed = parse_postgres_tls_options(url).unwrap();
        let pg_cfg = tokio_postgres::Config::from_str(&parsed.normalized_dsn).unwrap();
        let direct = pg_cfg.get_ssl_negotiation() == PgSslNegotiation::Direct;
        assert_eq!(direct, expected_direct, "url={url}");
    }

    let expected_alpn = vec![b"postgresql".to_vec()];
    assert_eq!(
        build_encrypt_only_rustls_config(true)
            .unwrap()
            .alpn_protocols,
        expected_alpn
    );
    assert!(
        build_encrypt_only_rustls_config(false)
            .unwrap()
            .alpn_protocols
            .is_empty()
    );

    for verify_hostname in [false, true] {
        assert_eq!(
            build_verified_rustls_config(&ca_source, verify_hostname, true)
                .unwrap()
                .alpn_protocols,
            expected_alpn
        );
        assert!(
            build_verified_rustls_config(&ca_source, verify_hostname, false)
                .unwrap()
                .alpn_protocols
                .is_empty()
        );
    }
}

// Public ECDSA P-256 test certificates (valid 2026-01-01 to 2048-01-01, no private keys).
const VERIFY_CA_TEST_ROOT_PEM: &str = "\
-----BEGIN CERTIFICATE-----\n\
MIIBjjCCATSgAwIBAgICEAEwCgYIKoZIzj0EAwIwLjEsMCoGA1UEAwwjamotY29t\n\
bWl0LWNsb3VkLXZlcmlmeS1jYS10ZXN0LXJvb3QwHhcNMjYwMTAxMDAwMDAwWhcN\n\
NDgwMTAxMDAwMDAwWjAuMSwwKgYDVQQDDCNqai1jb21taXQtY2xvdWQtdmVyaWZ5\n\
LWNhLXRlc3Qtcm9vdDBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABN3fqfDQ6Ckq\n\
5/B183dfPgoJ5DbNPZW6S7gK4UV+/xUknfLwwqlhvNgkGcxdtoyGPmXE1TT4Dz+/\n\
JLEvXKDX2pejQjBAMA8GA1UdEwEB/wQFMAMBAf8wDgYDVR0PAQH/BAQDAgEGMB0G\n\
A1UdDgQWBBTQ0FvMJgZ82kWIoo8y3Cj4KC2meDAKBggqhkjOPQQDAgNIADBFAiEA\n\
rRiQcqOlpPBf3aNuIgz1NA9ibE45O42adSjiGjnG00ACIFrXD8lFrDCBnZspPVn6\n\
C4lFUGFDm+6x+3Tm7qVhVx/Y\n\
-----END CERTIFICATE-----\n";

// Leaf certificate for DNS:db.example.com signed by VERIFY_CA_TEST_ROOT_PEM (no private key).
const VERIFY_CA_TEST_LEAF_PEM: &str = "\
-----BEGIN CERTIFICATE-----\n\
MIIByDCCAW+gAwIBAgICEAIwCgYIKoZIzj0EAwIwLjEsMCoGA1UEAwwjamotY29t\n\
bWl0LWNsb3VkLXZlcmlmeS1jYS10ZXN0LXJvb3QwHhcNMjYwMTAxMDAwMDAwWhcN\n\
NDgwMTAxMDAwMDAwWjAZMRcwFQYDVQQDDA5kYi5leGFtcGxlLmNvbTBZMBMGByqG\n\
SM49AgEGCCqGSM49AwEHA0IABNqI4aCIlFyaLlAkHJJ8Ha7vHorwcgi3FgJTjRlb\n\
/8LU/JspKG87bhgBXE5bYD0DzN/8tlaKNNt0uTV9Dly4OGGjgZEwgY4wDAYDVR0T\n\
AQH/BAIwADAOBgNVHQ8BAf8EBAMCB4AwEwYDVR0lBAwwCgYIKwYBBQUHAwEwGQYD\n\
VR0RBBIwEIIOZGIuZXhhbXBsZS5jb20wHQYDVR0OBBYEFF0qC+aoGH8I0B/pHBRX\n\
QSM7hwuSMB8GA1UdIwQYMBaAFNDQW8wmBnzaRYiijzLcKPgoLaZ4MAoGCCqGSM49\n\
BAMCA0cAMEQCICt3rKQgRgBGy41axE2pQPq9VnrIjb1yH4fAs3uLA0ASAiA6k2Ub\n\
dfoJQTgMfgERXBmhPuH8CG62VPS0AMi/ob6SwA==\n\
-----END CERTIFICATE-----\n";

// Independent public ECDSA P-256 test CA that did not sign VERIFY_CA_TEST_LEAF_PEM.
const VERIFY_CA_TEST_UNTRUSTED_ROOT_PEM: &str = "\
-----BEGIN CERTIFICATE-----\n\
MIIBjjCCATSgAwIBAgICIAEwCgYIKoZIzj0EAwIwLjEsMCoGA1UEAwwjamotY29t\n\
bWl0LWNsb3VkLXVudHJ1c3RlZC10ZXN0LXJvb3QwHhcNMjYwMTAxMDAwMDAwWhcN\n\
NDgwMTAxMDAwMDAwWjAuMSwwKgYDVQQDDCNqai1jb21taXQtY2xvdWQtdW50cnVz\n\
dGVkLXRlc3Qtcm9vdDBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABNv4mQCE0cpa\n\
/D42UPMqTZE/FFyqGAD88v9RRxzTG1FoS1f9R893c32COusqjsSr/EacaWS9ND9g\n\
/HsWqom1oGijQjBAMA8GA1UdEwEB/wQFMAMBAf8wDgYDVR0PAQH/BAQDAgEGMB0G\n\
A1UdDgQWBBSIJCcPVah42ArfOTlswAtzeUI9VzAKBggqhkjOPQQDAgNIADBFAiEA\n\
uv5RvU40QBkfBFdHQKuC05ybO1LUWqbymo0Dm7XAS1kCICd4+/KcgOOI/ysSH2pL\n\
rMCWT6KtB4RhLxmNyrxT0tWZ\n\
-----END CERTIFICATE-----\n";

#[test]
fn load_root_cert_store_handles_missing_empty_corrupt_and_redacts_url_paths() {
    let dir = tempfile::tempdir().unwrap();
    let redacted_url = "postgres://alice:***@db.example.com:5432/jj";

    // Missing file: CliPemFile reports the path; UrlPemFile reports only `redacted_url`.
    let missing_path = dir.path().join("TOPSECRET-missing.pem");
    let cli_err =
        load_root_cert_store(&CaCertSource::CliPemFile(missing_path.clone())).unwrap_err();
    assert!(matches!(cli_err, StoreError::InvalidArgument(_)));
    assert!(cli_err.to_string().contains("TOPSECRET-missing.pem"));

    let url_err = load_root_cert_store(&CaCertSource::UrlPemFile {
        path: missing_path,
        redacted_url: redacted_url.to_string(),
    })
    .unwrap_err();
    assert!(matches!(url_err, StoreError::InvalidArgument(_)));
    let url_msg = url_err.to_string();
    assert!(url_msg.contains(redacted_url), "unexpected msg: {url_msg}");
    assert!(
        !url_msg.contains("TOPSECRET"),
        "UrlPemFile error leaked raw sslrootcert path: {url_msg}"
    );

    // Empty file -> InvalidArgument with no X.509 certs (and no path leak for UrlPemFile).
    let empty_path = dir.path().join("TOPSECRET-empty.pem");
    std::fs::write(&empty_path, b"").unwrap();
    let cli_empty =
        load_root_cert_store(&CaCertSource::CliPemFile(empty_path.clone())).unwrap_err();
    assert!(matches!(cli_empty, StoreError::InvalidArgument(_)));
    assert!(cli_empty.to_string().contains("no valid X.509"));

    let url_empty = load_root_cert_store(&CaCertSource::UrlPemFile {
        path: empty_path,
        redacted_url: redacted_url.to_string(),
    })
    .unwrap_err();
    assert!(matches!(url_empty, StoreError::InvalidArgument(_)));
    assert!(!url_empty.to_string().contains("TOPSECRET"));

    // Corrupt PEM -> InvalidArgument parse error (and no path leak for UrlPemFile).
    let corrupt_path = dir.path().join("TOPSECRET-corrupt.pem");
    std::fs::write(
        &corrupt_path,
        "-----BEGIN CERTIFICATE-----\n!!!not-valid-base64!!!\n-----END CERTIFICATE-----\n",
    )
    .unwrap();
    let cli_corrupt =
        load_root_cert_store(&CaCertSource::CliPemFile(corrupt_path.clone())).unwrap_err();
    assert!(matches!(cli_corrupt, StoreError::InvalidArgument(_)));
    assert!(cli_corrupt.to_string().contains("failed to parse PEM"));

    let url_corrupt = load_root_cert_store(&CaCertSource::UrlPemFile {
        path: corrupt_path,
        redacted_url: redacted_url.to_string(),
    })
    .unwrap_err();
    assert!(matches!(url_corrupt, StoreError::InvalidArgument(_)));
    assert!(!url_corrupt.to_string().contains("TOPSECRET"));

    // Valid PEM.
    let valid_path = dir.path().join("valid-ca.pem");
    std::fs::write(&valid_path, VERIFY_CA_TEST_ROOT_PEM).unwrap();
    let roots = load_root_cert_store(&CaCertSource::CliPemFile(valid_path)).unwrap();
    assert_eq!(roots.len(), 1);
}

#[test]
fn verify_ca_server_verifier_enforces_ca_and_validity_while_skipping_hostname() {
    ensure_rustls_crypto_provider();
    let provider = Arc::new(rustls::crypto::ring::default_provider());

    let dir = tempfile::tempdir().unwrap();
    let ca_path = dir.path().join("ca.pem");
    let untrusted_ca_path = dir.path().join("untrusted-ca.pem");
    std::fs::write(&ca_path, VERIFY_CA_TEST_ROOT_PEM).unwrap();
    std::fs::write(&untrusted_ca_path, VERIFY_CA_TEST_UNTRUSTED_ROOT_PEM).unwrap();

    let trusted_roots = Arc::new(load_root_cert_store(&CaCertSource::CliPemFile(ca_path)).unwrap());
    let untrusted_roots =
        Arc::new(load_root_cert_store(&CaCertSource::CliPemFile(untrusted_ca_path)).unwrap());
    let leaf = CertificateDer::from_pem_slice(VERIFY_CA_TEST_LEAF_PEM.as_bytes()).unwrap();

    let webpki = WebPkiServerVerifier::builder_with_provider(trusted_roots, Arc::clone(&provider))
        .build()
        .unwrap();
    let verify_ca = VerifyCaServerVerifier {
        inner: Arc::clone(&webpki),
    };

    let matching_name = ServerName::try_from("db.example.com").unwrap();
    let mismatched_name = ServerName::try_from("other.example.com").unwrap();
    // Fixed timestamps inside (2027-01-15), after (2050-01-01), and before (2025-01-01)
    // the 2026-01-01..2048-01-01 certificate validity window.
    let valid_time = UnixTime::since_unix_epoch(Duration::from_secs(1_800_000_000));
    let expired_time = UnixTime::since_unix_epoch(Duration::from_secs(2_524_608_000));
    let not_yet_valid_time = UnixTime::since_unix_epoch(Duration::from_secs(1_735_689_600));

    // Matching SAN + trusted CA + valid time passes both verify-full and verify-ca.
    webpki
        .verify_server_cert(&leaf, &[], &matching_name, &[], valid_time)
        .expect("matching SAN should pass WebPkiServerVerifier");
    verify_ca
        .verify_server_cert(&leaf, &[], &matching_name, &[], valid_time)
        .expect("matching SAN should pass VerifyCaServerVerifier");

    // Mismatched SAN fails WebPkiServerVerifier (`verify-full`) but passes `verify-ca`.
    let full_mismatch = webpki
        .verify_server_cert(&leaf, &[], &mismatched_name, &[], valid_time)
        .unwrap_err();
    assert!(
        matches!(
            full_mismatch,
            RustlsError::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. }
            )
        ),
        "expected hostname mismatch error from WebPkiServerVerifier, got {full_mismatch:?}"
    );
    verify_ca
        .verify_server_cert(&leaf, &[], &mismatched_name, &[], valid_time)
        .expect("VerifyCaServerVerifier must accept CA-signed cert with mismatched SAN");

    // Untrusted CA is rejected even with a matching SAN.
    let untrusted_webpki = WebPkiServerVerifier::builder_with_provider(untrusted_roots, provider)
        .build()
        .unwrap();
    let untrusted_verify_ca = VerifyCaServerVerifier {
        inner: untrusted_webpki,
    };
    let untrusted_err = untrusted_verify_ca
        .verify_server_cert(&leaf, &[], &matching_name, &[], valid_time)
        .unwrap_err();
    assert!(
        matches!(
            untrusted_err,
            RustlsError::InvalidCertificate(CertificateError::UnknownIssuer)
        ),
        "expected UnknownIssuer from untrusted CA, got {untrusted_err:?}"
    );

    // Expired and not-yet-valid certificates are still rejected by VerifyCaServerVerifier.
    let expired_err = verify_ca
        .verify_server_cert(&leaf, &[], &matching_name, &[], expired_time)
        .unwrap_err();
    assert!(
        matches!(
            expired_err,
            RustlsError::InvalidCertificate(
                CertificateError::Expired | CertificateError::ExpiredContext { .. }
            )
        ),
        "expected Expired error, got {expired_err:?}"
    );

    let not_yet_err = verify_ca
        .verify_server_cert(&leaf, &[], &matching_name, &[], not_yet_valid_time)
        .unwrap_err();
    assert!(
        matches!(
            not_yet_err,
            RustlsError::InvalidCertificate(
                CertificateError::NotValidYet | CertificateError::NotValidYetContext { .. }
            )
        ),
        "expected NotValidYet error, got {not_yet_err:?}"
    );
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SqlToken {
    Word(String),
    QuotedIdent(String),
    StringLit,
    Punct(char),
    Other,
}

fn tokenize_postgres_ddl(sql: &str) -> Result<Vec<SqlToken>, String> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;

    while i < bytes.len() {
        let b = bytes[i];

        // Skip whitespace.
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }

        // Line comment: `-- ...` through newline or EOF.
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }

        // Nested PostgreSQL block comment: `/* ... /* ... */ ... */`.
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            let mut depth = 1usize;
            while i < bytes.len() && depth > 0 {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if depth != 0 {
                return Err("unterminated SQL block comment".to_string());
            }
            continue;
        }

        // Single-quoted string literal with `''` escaping.
        if b == b'\'' {
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            if !closed {
                return Err("unterminated SQL single-quoted string literal".to_string());
            }
            tokens.push(SqlToken::StringLit);
            continue;
        }

        // Double-quoted identifier with `""` escaping (preserves exact case).
        if b == b'"' {
            i += 1;
            let mut ident_bytes = Vec::new();
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    if bytes.get(i + 1) == Some(&b'"') {
                        ident_bytes.push(b'"');
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    ident_bytes.push(bytes[i]);
                    i += 1;
                }
            }
            if !closed {
                return Err("unterminated SQL double-quoted identifier".to_string());
            }
            let ident = String::from_utf8(ident_bytes)
                .map_err(|e| format!("invalid UTF-8 in double-quoted identifier: {e}"))?;
            tokens.push(SqlToken::QuotedIdent(ident));
            continue;
        }

        // PostgreSQL dollar-quoted string literal: `$$...$$` or `$tag$...$tag$`.
        if b == b'$' {
            let mut j = i + 1;
            let is_dollar_quote = if bytes.get(j) == Some(&b'$') {
                j += 1;
                true
            } else if bytes
                .get(j)
                .is_some_and(|&c| c.is_ascii_alphabetic() || c == b'_')
            {
                j += 1;
                while bytes
                    .get(j)
                    .is_some_and(|&c| c.is_ascii_alphanumeric() || c == b'_')
                {
                    j += 1;
                }
                if bytes.get(j) == Some(&b'$') {
                    j += 1;
                    true
                } else {
                    false
                }
            } else {
                false
            };
            if is_dollar_quote {
                let delimiter = &sql[i..j];
                let Some(end_rel) = sql[j..].find(delimiter) else {
                    return Err(format!(
                        "unterminated SQL dollar-quoted string literal starting with {delimiter}"
                    ));
                };
                i = j + end_rel + delimiter.len();
                tokens.push(SqlToken::StringLit);
                continue;
            }
        }

        // Unquoted identifier or keyword (PostgreSQL folds ASCII letters to lowercase).
        if b.is_ascii_alphabetic() || b == b'_' || !b.is_ascii() {
            let start = i;
            let ch = sql[i..].chars().next().unwrap();
            i += ch.len_utf8();
            while i < bytes.len() {
                let next_b = bytes[i];
                if next_b.is_ascii_alphanumeric() || next_b == b'_' || next_b == b'$' {
                    i += 1;
                } else if !next_b.is_ascii() {
                    let next_ch = sql[i..].chars().next().unwrap();
                    if next_ch.is_whitespace() {
                        break;
                    }
                    i += next_ch.len_utf8();
                } else {
                    break;
                }
            }
            tokens.push(SqlToken::Word(sql[start..i].to_ascii_lowercase()));
            continue;
        }

        match b {
            b';' | b'(' | b')' | b'.' | b',' => {
                tokens.push(SqlToken::Punct(b as char));
                i += 1;
            }
            _ => {
                tokens.push(SqlToken::Other);
                i += 1;
            }
        }
    }

    Ok(tokens)
}

fn parse_sql_ident(token: Option<&SqlToken>) -> Result<String, String> {
    match token {
        Some(SqlToken::Word(w)) => Ok(w.clone()),
        Some(SqlToken::QuotedIdent(q)) if !q.is_empty() => Ok(q.clone()),
        Some(SqlToken::QuotedIdent(_)) => Err("empty quoted SQL identifier".to_string()),
        other => Err(format!("expected SQL identifier, found {other:?}")),
    }
}

fn parse_sql_relation_name(tokens: &[SqlToken], idx: &mut usize) -> Result<String, String> {
    let first = parse_sql_ident(tokens.get(*idx))?;
    *idx += 1;
    if matches!(tokens.get(*idx), Some(SqlToken::Punct('.'))) {
        *idx += 1;
        let second = parse_sql_ident(tokens.get(*idx))?;
        *idx += 1;
        if matches!(tokens.get(*idx), Some(SqlToken::Punct('.'))) {
            return Err(format!(
                "unexpected multi-part qualified relation name '{first}.{second}.*'"
            ));
        }
        Ok(second)
    } else {
        Ok(first)
    }
}

fn expect_sql_word(tokens: &[SqlToken], idx: &mut usize, expected: &str) -> Result<(), String> {
    match tokens.get(*idx) {
        Some(SqlToken::Word(w)) if w == expected => {
            *idx += 1;
            Ok(())
        }
        other => Err(format!("expected keyword '{expected}', found {other:?}")),
    }
}

fn verify_statement_tail(stmt: &[SqlToken], start_idx: usize, context: &str) -> Result<(), String> {
    let mut paren_depth = 0usize;
    for tok in &stmt[start_idx..] {
        match tok {
            SqlToken::Punct('(') => paren_depth += 1,
            SqlToken::Punct(')') => {
                paren_depth = paren_depth
                    .checked_sub(1)
                    .ok_or_else(|| format!("unmatched ')' in {context}"))?;
            }
            SqlToken::Word(w) if w == "create" => {
                return Err(format!(
                    "unexpected nested 'CREATE' inside {context} (missing semicolon?)"
                ));
            }
            _ => {}
        }
    }
    if paren_depth != 0 {
        return Err(format!("unclosed '(' in {context}"));
    }
    Ok(())
}

fn extract_postgres_schema_relations(ddl: &str) -> Result<Vec<String>, String> {
    let tokens = tokenize_postgres_ddl(ddl)?;
    let mut relations = Vec::new();

    for stmt in tokens.split(|t| matches!(t, SqlToken::Punct(';'))) {
        if stmt.is_empty() {
            continue;
        }
        let mut idx = 0;
        if !matches!(stmt.first(), Some(SqlToken::Word(w)) if w == "create") {
            return Err(format!(
                "unexpected non-CREATE DDL statement starting with {:?}",
                stmt.first()
            ));
        }
        idx += 1;

        match stmt.get(idx) {
            Some(SqlToken::Word(w)) if w == "table" => {
                idx += 1;
                expect_sql_word(stmt, &mut idx, "if")
                    .and_then(|()| expect_sql_word(stmt, &mut idx, "not"))
                    .and_then(|()| expect_sql_word(stmt, &mut idx, "exists"))
                    .map_err(|e| format!("CREATE TABLE must specify IF NOT EXISTS ({e})"))?;
                let name = parse_sql_relation_name(stmt, &mut idx)?;
                if !matches!(stmt.get(idx), Some(SqlToken::Punct('('))) {
                    return Err(format!(
                        "expected '(' after CREATE TABLE IF NOT EXISTS {name}, found {:?}",
                        stmt.get(idx)
                    ));
                }
                verify_statement_tail(stmt, idx, &format!("CREATE TABLE {name}"))?;
                relations.push(name);
            }
            Some(SqlToken::Word(w)) if w == "unique" || w == "index" => {
                if w == "unique" {
                    idx += 1;
                    expect_sql_word(stmt, &mut idx, "index")
                        .map_err(|e| format!("expected INDEX after CREATE UNIQUE ({e})"))?;
                } else {
                    idx += 1;
                }
                expect_sql_word(stmt, &mut idx, "if")
                    .and_then(|()| expect_sql_word(stmt, &mut idx, "not"))
                    .and_then(|()| expect_sql_word(stmt, &mut idx, "exists"))
                    .map_err(|e| {
                        format!("CREATE [UNIQUE] INDEX must specify IF NOT EXISTS ({e})")
                    })?;
                if matches!(stmt.get(idx), Some(SqlToken::Word(w)) if w == "on") {
                    return Err(
                        "CREATE [UNIQUE] INDEX must specify an explicit index name before ON"
                            .to_string(),
                    );
                }
                let name = parse_sql_relation_name(stmt, &mut idx)?;
                expect_sql_word(stmt, &mut idx, "on").map_err(|e| {
                    format!("expected ON after CREATE [UNIQUE] INDEX IF NOT EXISTS {name} ({e})")
                })?;
                if matches!(stmt.get(idx), Some(SqlToken::Word(w)) if w == "only") {
                    idx += 1;
                }
                let _target_table = parse_sql_relation_name(stmt, &mut idx)?;
                verify_statement_tail(stmt, idx, &format!("CREATE INDEX {name}"))?;
                relations.push(name);
            }
            other => {
                return Err(format!(
                    "unsupported or unexpected CREATE DDL statement starting with CREATE {other:?}"
                ));
            }
        }
    }

    Ok(relations)
}

#[test]
fn expected_schema_relations_matches_postgres_schema_ddl() {
    use std::collections::BTreeSet;

    let parsed = extract_postgres_schema_relations(POSTGRES_SCHEMA)
        .expect("postgres_schema.sql must parse cleanly into tracked relations");
    assert!(
        !parsed.is_empty(),
        "postgres_schema.sql must declare at least one relation"
    );

    let mut parsed_set = BTreeSet::new();
    for rel in &parsed {
        assert!(
            parsed_set.insert(rel.as_str()),
            "duplicate relation '{rel}' declared in postgres_schema.sql"
        );
    }

    let mut expected_set = BTreeSet::new();
    for &rel in EXPECTED_SCHEMA_RELATIONS {
        assert!(
            expected_set.insert(rel),
            "duplicate relation '{rel}' in EXPECTED_SCHEMA_RELATIONS"
        );
    }

    let missing_from_expected: Vec<_> = parsed_set.difference(&expected_set).copied().collect();
    let extra_in_expected: Vec<_> = expected_set.difference(&parsed_set).copied().collect();
    assert_eq!(
        parsed_set, expected_set,
        "EXPECTED_SCHEMA_RELATIONS drifted from server/sql/postgres_schema.sql: \
         missing_from_expected={missing_from_expected:?}, extra_in_expected={extra_in_expected:?}"
    );
}

#[test]
fn postgres_schema_relation_parser_handles_sql_syntax_and_rejects_drift_risks() {
    let valid_ddl = r#"
        -- Line comment mentioning CREATE TABLE fake_line_comment (id INT);
        /* Outer block comment
           /* Nested block comment mentioning CREATE INDEX fake_nested ON foo (id); */
           still commented CREATE UNIQUE INDEX fake_outer ON foo (id);
        */
        create
          table
          if   not   exists
          public.Alpha_Table (
            id INT PRIMARY KEY,
            note TEXT DEFAULT 'CREATE TABLE fake_in_string (id INT);',
            body TEXT DEFAULT $tag$CREATE INDEX fake_in_dollar ON alpha_table (id);$tag$
          );

        CrEaTe UnIqUe InDeX
          If NoT eXiStS "public"."Beta""Idx"
          On OnLy public.Alpha_Table (id);

        CREATE INDEX IF NOT EXISTS "MixedCaseIdx" ON "my""table" (id);
        CREATE TABLE IF NOT EXISTS "my""table" (id INT PRIMARY KEY);
    "#;
    assert_eq!(
        extract_postgres_schema_relations(valid_ddl).unwrap(),
        vec![
            "alpha_table".to_string(),
            "Beta\"Idx".to_string(),
            "MixedCaseIdx".to_string(),
            "my\"table".to_string(),
        ]
    );

    for (label, bad_ddl) in [
        (
            "CREATE TABLE without IF NOT EXISTS",
            "CREATE TABLE foo (id INT);",
        ),
        (
            "CREATE INDEX without IF NOT EXISTS",
            "CREATE INDEX idx_foo ON foo (id);",
        ),
        (
            "CREATE UNIQUE INDEX without IF NOT EXISTS",
            "CREATE UNIQUE INDEX idx_foo ON foo (id);",
        ),
        (
            "unnamed CREATE INDEX",
            "CREATE INDEX IF NOT EXISTS ON foo (id);",
        ),
        (
            "CREATE INDEX CONCURRENTLY",
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_foo ON foo (id);",
        ),
        (
            "CREATE UNLOGGED TABLE",
            "CREATE UNLOGGED TABLE IF NOT EXISTS foo (id INT);",
        ),
        ("CREATE VIEW", "CREATE VIEW foo_view AS SELECT 1;"),
        (
            "missing semicolon between CREATE statements",
            "CREATE TABLE IF NOT EXISTS a (id INT) CREATE TABLE IF NOT EXISTS b (id INT);",
        ),
        (
            "unexpected non-CREATE statement",
            "ALTER TABLE foo ADD COLUMN bar INT;",
        ),
        (
            "3-part qualified relation name",
            "CREATE TABLE IF NOT EXISTS db.public.foo (id INT);",
        ),
        (
            "unterminated block comment",
            "/* unterminated CREATE TABLE IF NOT EXISTS foo (id INT);",
        ),
        (
            "unterminated string literal",
            "CREATE TABLE IF NOT EXISTS foo (note TEXT DEFAULT 'oops);",
        ),
        (
            "unterminated double-quoted identifier",
            "CREATE TABLE IF NOT EXISTS \"foo (id INT);",
        ),
    ] {
        assert!(
            extract_postgres_schema_relations(bad_ddl).is_err(),
            "expected parser to reject {label}: {bad_ddl}"
        );
    }
}

#[tokio::test]
async fn tx_retry_backoff_increments_counter_once_and_skips_when_deadline_aborts() {
    use std::sync::atomic::{AtomicU64, Ordering};

    // When remaining deadline is shorter than the backoff delay, return DeadlineExceeded and
    // leave the retry counter untouched.
    let counter = AtomicU64::new(0);
    let tight_deadline = std::time::Instant::now() + Duration::from_millis(1);
    let err = crate::resilience::with_rpc_deadline(
        Some(tight_deadline),
        sleep_tx_retry_backoff(Some(&counter), 0),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, StoreError::DeadlineExceeded(_)),
        "expected DeadlineExceeded when backoff exceeds remaining deadline, got {err:?}"
    );
    assert_eq!(
        counter.load(Ordering::Relaxed),
        0,
        "deadline-aborted retry must not increment tx_retries"
    );

    // When sufficient deadline budget remains, sleep proceeds and increments tx_retries exactly once.
    let ample_deadline = std::time::Instant::now() + Duration::from_secs(5);
    crate::resilience::with_rpc_deadline(
        Some(ample_deadline),
        sleep_tx_retry_backoff(Some(&counter), 0),
    )
    .await
    .expect("retry backoff should succeed within ample deadline");
    assert_eq!(
        counter.load(Ordering::Relaxed),
        1,
        "successful retry backoff must increment tx_retries exactly once"
    );
}

#[tokio::test]
async fn bounded_cancel_request_limits_concurrency_skips_when_saturated_and_releases_permits() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::{Semaphore, watch};

    let limiter = Arc::new(Semaphore::new(2));
    let (release_tx, release_rx) = watch::channel(false);
    let started = Arc::new(AtomicUsize::new(0));

    // Saturate both cancel permits with stalled cancel futures.
    for _ in 0..2 {
        let mut rx = release_rx.clone();
        let started_c = Arc::clone(&started);
        assert!(spawn_bounded_cancel_request(
            &limiter,
            Duration::from_secs(5),
            async move {
                started_c.fetch_add(1, Ordering::SeqCst);
                let _ = rx.wait_for(|&open| open).await;
                Ok::<(), &'static str>(())
            },
        ));
    }
    assert_eq!(limiter.available_permits(), 0);

    // While saturated, additional cancel requests are skipped immediately without running.
    let skipped_ran = Arc::new(AtomicUsize::new(0));
    let skipped_c = Arc::clone(&skipped_ran);
    assert!(!spawn_bounded_cancel_request(
        &limiter,
        Duration::from_secs(5),
        async move {
            skipped_c.fetch_add(1, Ordering::SeqCst);
            Ok::<(), &'static str>(())
        },
    ));
    tokio::task::yield_now().await;
    assert_eq!(skipped_ran.load(Ordering::SeqCst), 0);

    // Releasing the in-flight cancels restores all permits.
    let _ = release_tx.send(true);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while limiter.available_permits() < 2 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(started.load(Ordering::SeqCst), 2);

    // A cancel task that hits its timeout also releases its permit promptly.
    assert!(spawn_bounded_cancel_request(
        &limiter,
        Duration::from_millis(30),
        async move {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok::<(), &'static str>(())
        },
    ));
    assert_eq!(limiter.available_permits(), 1);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while limiter.available_permits() < 2 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn evict_on_incomplete_bounds_cancel_requests_on_drop_and_evicts_all_clients() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpListener;
    use tokio::sync::{Semaphore, watch};

    const CANCEL_REQUEST_CODE: [u8; 4] = [0x04, 0xd2, 0x16, 0x2e];

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel_requests = Arc::new(AtomicUsize::new(0));
    let (release_cancel_tx, release_cancel_rx) = watch::channel(false);

    let cancel_count_srv = Arc::clone(&cancel_requests);
    let mock_pg = tokio::spawn(async move {
        let mut next_pid = 1000i32;
        while let Ok((mut stream, _)) = listener.accept().await {
            let cancel_count = Arc::clone(&cancel_count_srv);
            let mut release_rx = release_cancel_rx.clone();
            let pid = next_pid;
            next_pid += 1;
            tokio::spawn(async move {
                let mut hdr = [0u8; 8];
                if stream.read_exact(&mut hdr).await.is_err() {
                    return;
                }
                let msg_len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
                let code = [hdr[4], hdr[5], hdr[6], hdr[7]];
                let remaining = msg_len.saturating_sub(8);
                let mut rest = vec![0u8; remaining];
                if remaining > 0 && stream.read_exact(&mut rest).await.is_err() {
                    return;
                }
                if code == CANCEL_REQUEST_CODE {
                    cancel_count.fetch_add(1, Ordering::SeqCst);
                    let _ = release_rx.wait_for(|&open| open).await;
                    return;
                }
                // Minimal PostgreSQL v3 startup handshake: AuthenticationOk + BackendKeyData +
                // ReadyForQuery ('I'), then keep the socket open until client eviction closes it.
                let mut handshake = Vec::new();
                handshake.extend_from_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0]);
                handshake.push(b'K');
                handshake.extend_from_slice(&12u32.to_be_bytes());
                handshake.extend_from_slice(&pid.to_be_bytes());
                handshake.extend_from_slice(&42i32.to_be_bytes());
                handshake.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
                if stream.write_all(&handshake).await.is_err() {
                    return;
                }
                let mut buf = [0u8; 64];
                while let Ok(n) = stream.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                }
            });
        }
    });

    let mut pg_cfg = tokio_postgres::Config::new();
    pg_cfg
        .host("127.0.0.1")
        .port(addr.port())
        .user("jj")
        .dbname("jj")
        .ssl_mode(PgSslMode::Disable);
    let mgr = Manager::from_config(
        pg_cfg,
        NoTls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        },
    );
    let pool = Pool::builder(mgr)
        .max_size(4)
        .runtime(Runtime::Tokio1)
        .build()
        .unwrap();

    let limiter = Arc::new(Semaphore::new(2));
    let mut guards = Vec::new();
    for _ in 0..3 {
        let mut guard = EvictOnIncomplete::new(
            pool.get().await.unwrap(),
            PgCancelTls::NoTls,
            Arc::clone(&limiter),
        );
        guard.arm_cancel_on_drop();
        guards.push(guard);
    }

    // Dropping 3 armed guards with only 2 cancel permits evicts all 3 connections from the pool
    // while bounding concurrent out-of-band CancelRequest tasks to 2.
    drop(guards);
    assert_eq!(pool.status().size, 0);
    assert_eq!(limiter.available_permits(), 0);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while cancel_requests.load(Ordering::SeqCst) < 2 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        cancel_requests.load(Ordering::SeqCst),
        2,
        "saturated 3rd guard must skip spawning a CancelRequest"
    );

    // Releasing the mock cancel handler lets the 2 in-flight cancels complete and free permits.
    let _ = release_cancel_tx.send(true);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while limiter.available_permits() < 2 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // A subsequent armed drop acquires a freed permit and delivers a 3rd CancelRequest.
    let mut next_guard = EvictOnIncomplete::new(
        pool.get().await.unwrap(),
        PgCancelTls::NoTls,
        Arc::clone(&limiter),
    );
    next_guard.arm_cancel_on_drop();
    drop(next_guard);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while cancel_requests.load(Ordering::SeqCst) < 3 || limiter.available_permits() < 2 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    mock_pg.abort();
}

#[tokio::test]
async fn prepare_cached_fails_fast_on_expired_deadline_and_evicts_on_timeout() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpListener;
    use tokio::sync::Semaphore;

    const CANCEL_REQUEST_CODE: [u8; 4] = [0x04, 0xd2, 0x16, 0x2e];

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel_requests = Arc::new(AtomicUsize::new(0));
    let cancel_count_srv = Arc::clone(&cancel_requests);

    let mock_pg = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let cancel_count = Arc::clone(&cancel_count_srv);
            tokio::spawn(async move {
                let mut hdr = [0u8; 8];
                if stream.read_exact(&mut hdr).await.is_err() {
                    return;
                }
                let msg_len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
                let code = [hdr[4], hdr[5], hdr[6], hdr[7]];
                let remaining = msg_len.saturating_sub(8);
                let mut rest = vec![0u8; remaining];
                if remaining > 0 && stream.read_exact(&mut rest).await.is_err() {
                    return;
                }
                if code == CANCEL_REQUEST_CODE {
                    cancel_count.fetch_add(1, Ordering::SeqCst);
                    return;
                }
                // Minimal PostgreSQL v3 startup handshake: AuthenticationOk + BackendKeyData +
                // ReadyForQuery ('I'), then stall on subsequent messages (such as Parse) until
                // the client evicts the connection.
                let mut handshake = Vec::new();
                handshake.extend_from_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0]);
                handshake.push(b'K');
                handshake.extend_from_slice(&12u32.to_be_bytes());
                handshake.extend_from_slice(&1000i32.to_be_bytes());
                handshake.extend_from_slice(&42i32.to_be_bytes());
                handshake.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
                if stream.write_all(&handshake).await.is_err() {
                    return;
                }
                let mut buf = [0u8; 64];
                while let Ok(n) = stream.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                }
            });
        }
    });

    let mut pg_cfg = tokio_postgres::Config::new();
    pg_cfg
        .host("127.0.0.1")
        .port(addr.port())
        .user("jj")
        .dbname("jj")
        .ssl_mode(PgSslMode::Disable);
    let mgr = Manager::from_config(
        pg_cfg,
        NoTls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        },
    );
    let pool = Pool::builder(mgr)
        .max_size(1)
        .runtime(Runtime::Tokio1)
        .build()
        .unwrap();

    let limiter = Arc::new(Semaphore::new(2));

    // Already-expired deadline fails fast without touching the wire and returns the connection.
    {
        let mut guard = EvictOnIncomplete::new(
            pool.get().await.unwrap(),
            PgCancelTls::NoTls,
            Arc::clone(&limiter),
        );
        let expired = std::time::Instant::now()
            .checked_sub(Duration::from_secs(1))
            .unwrap_or_else(std::time::Instant::now);
        let err =
            crate::resilience::with_rpc_deadline(Some(expired), guard.prepare_cached("SELECT 1"))
                .await
                .unwrap_err();
        assert!(
            matches!(err, StoreError::DeadlineExceeded(_)),
            "expected DeadlineExceeded on expired deadline, got {err:?}"
        );
    }
    let status = pool.status();
    assert_eq!(status.size, 1, "untouched connection must remain in pool");
    assert_eq!(
        status.available, 1,
        "untouched connection must be returned to pool"
    );
    assert_eq!(cancel_requests.load(Ordering::SeqCst), 0);

    // Mid-prepare timeout evicts the connection and sends a best-effort CancelRequest.
    {
        let mut guard = EvictOnIncomplete::new(
            pool.get().await.unwrap(),
            PgCancelTls::NoTls,
            Arc::clone(&limiter),
        );
        let short_deadline = std::time::Instant::now() + Duration::from_millis(30);
        let err = crate::resilience::with_rpc_deadline(
            Some(short_deadline),
            guard.prepare_cached("SELECT 1"),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, StoreError::DeadlineExceeded(_)),
            "expected DeadlineExceeded on stalled prepare, got {err:?}"
        );
    }
    assert_eq!(
        pool.status().size,
        0,
        "timed-out prepare must evict the connection"
    );
    let wait_until = tokio::time::Instant::now() + Duration::from_secs(2);
    while cancel_requests.load(Ordering::SeqCst) < 1 {
        assert!(tokio::time::Instant::now() < wait_until);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    mock_pg.abort();
}

#[tokio::test]
async fn stale_prepared_statement_evicts_poisoned_connection() {
    let require_pg = std::env::var("JJ_SERVER_REQUIRE_POSTGRES")
        .ok()
        .is_some_and(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "yes" | "YES"));
    let url = std::env::var("POSTGRES_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            std::env::var("DATABASE_URL")
                .ok()
                .filter(|s| !s.trim().is_empty())
        });
    let Some(url) = url else {
        if require_pg {
            panic!(
                "stale_prepared_statement_evicts_poisoned_connection: JJ_SERVER_REQUIRE_POSTGRES is set, \
                 but neither POSTGRES_URL nor DATABASE_URL is configured"
            );
        }
        return;
    };

    let cfg = PostgresConnectConfig {
        url,
        max_conns: 1,
        auto_migrate: true,
        ..Default::default()
    };
    let store = match PostgresMetadataStore::connect(&cfg).await {
        Ok(store) => store,
        Err(err) if require_pg => panic!(
            "stale_prepared_statement_evicts_poisoned_connection: JJ_SERVER_REQUIRE_POSTGRES is set, \
             but PostgreSQL connect failed: {err}"
        ),
        Err(err) => {
            eprintln!("skipping stale_prepared_statement_evicts_poisoned_connection: {err}");
            return;
        }
    };

    // Warm the per-connection prepared statement cache on the sole pooled connection.
    assert!(
        !store
            .is_project_registered("stale-stmt-repro-nonexistent")
            .await
            .unwrap()
    );

    // Clear server-side prepared statements on that backend without clearing deadpool's cache.
    {
        let client = store.pool.get().await.unwrap();
        client.batch_execute("DEALLOCATE ALL").await.unwrap();
    }

    // First call hits SQLSTATE 26000 (invalid_sql_statement_name) and must evict the poisoned
    // connection rather than returning it to the pool.
    let first = store
        .is_project_registered("stale-stmt-repro-nonexistent")
        .await;
    assert!(
        matches!(first, Err(StoreError::Backend(_))),
        "expected Backend error after DEALLOCATE ALL, got {first:?}"
    );

    // Next call gets a fresh connection from the pool and succeeds.
    assert!(
        !store
            .is_project_registered("stale-stmt-repro-nonexistent")
            .await
            .expect("replacement connection after eviction should succeed")
    );

    // Replacement connection must have post_create session timeouts applied.
    let client = store.pool.get().await.unwrap();
    let row = client
        .query_one("SHOW statement_timeout", &[])
        .await
        .unwrap();
    let timeout: String = row.get(0);
    assert_eq!(timeout, "1min");
}

#[tokio::test]
async fn run_tx_with_retry_evicts_connection_on_stale_prepared_statement() {
    let require_pg = std::env::var("JJ_SERVER_REQUIRE_POSTGRES")
        .ok()
        .is_some_and(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "yes" | "YES"));
    let url = std::env::var("POSTGRES_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            std::env::var("DATABASE_URL")
                .ok()
                .filter(|s| !s.trim().is_empty())
        });
    let Some(url) = url else {
        if require_pg {
            panic!(
                "run_tx_with_retry_evicts_connection_on_stale_prepared_statement: \
                 JJ_SERVER_REQUIRE_POSTGRES is set, but neither POSTGRES_URL nor DATABASE_URL is configured"
            );
        }
        return;
    };

    let cfg = PostgresConnectConfig {
        url,
        max_conns: 1,
        auto_migrate: true,
        ..Default::default()
    };
    let store = match PostgresMetadataStore::connect(&cfg).await {
        Ok(store) => store,
        Err(err) if require_pg => panic!(
            "run_tx_with_retry_evicts_connection_on_stale_prepared_statement: \
             JJ_SERVER_REQUIRE_POSTGRES is set, but PostgreSQL connect failed: {err}"
        ),
        Err(err) => {
            eprintln!(
                "skipping run_tx_with_retry_evicts_connection_on_stale_prepared_statement: {err}"
            );
            return;
        }
    };

    let initial_pid: i32 = store
        .run_tx_with_retry(|tx| {
            Box::pin(async move {
                let row = tx.query_one("SELECT pg_backend_pid()", &[]).await?;
                Ok(Ok(row.get::<_, i32>(0)))
            })
        })
        .await
        .unwrap();

    // Trigger SQLSTATE 26000 (invalid_sql_statement_name) inside a transaction.
    let err = store
        .run_tx_with_retry(|tx| {
            Box::pin(async move {
                tx.batch_execute("EXECUTE missing_prepared_stmt_for_eviction_test")
                    .await?;
                Ok(Ok(()))
            })
        })
        .await
        .unwrap_err();
    assert!(
        matches!(err, StoreError::Backend(_)),
        "expected Backend error on SQLSTATE 26000, got {err:?}"
    );

    // The next transaction must run on a replacement backend rather than the evicted one.
    let replacement_pid: i32 = store
        .run_tx_with_retry(|tx| {
            Box::pin(async move {
                let row = tx.query_one("SELECT pg_backend_pid()", &[]).await?;
                Ok(Ok(row.get::<_, i32>(0)))
            })
        })
        .await
        .unwrap();
    assert_ne!(
        replacement_pid, initial_pid,
        "run_tx_with_retry must evict the connection on SQLSTATE 26000 instead of returning it"
    );
}
