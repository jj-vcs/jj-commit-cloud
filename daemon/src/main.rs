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

//! CLI entry point and process lifecycle wrapper for the `jj-server-daemon` binary.
//!
//! # Authority and Crash-Safety Ordering
//! Empty or whitespace-only path environment variables fall back to per-user defaults before
//! resolving `state_dir`, `socket_path`, and `cache_dir`. Legacy invocations passing `--socket`
//! without `--state-dir` or `--listen` disable discovery files so ad-hoc test or per-workspace
//! sockets never acquire or clobber the user's primary `state_dir` lock, `daemon.json`, or
//! `daemon.stats.json`.
//!
//! # Concurrency and Merge Invariants
//! All concurrency, singleflight, and state-directory lock enforcement live in
//! [`jj_server_daemon::run_daemon`]; this binary forwards `SIGINT`/`SIGTERM` into a
//! single graceful shutdown signal.
//!
//! # Cross-Process and RPC Boundaries
//! Accepts `--upstream` (legacy `--server`), `--allow-upstream`, `--socket`, `--listen`,
//! `--memory-cache-mb`, `--max-disk-cache-mb`, `--disable-disk-cache`, and
//! `--idle-timeout-secs` (legacy `--idle-timeout`) via CLI flags or `JJ_SERVER_*` environment vars.

use std::ffi::OsStr;
use std::net::SocketAddr;
use std::path::PathBuf;

use clap::builder::{BoolishValueParser, OsStringValueParser, PossibleValue, TypedValueParser};
use clap::{ArgAction, Parser};
use jj_server_daemon::{
    DEFAULT_MAX_DISK_CACHE_MB, DaemonConfig, default_daemon_cache_dir, default_daemon_state_dir,
    run_daemon,
};

fn permissive_path_parser() -> impl TypedValueParser<Value = PathBuf> {
    OsStringValueParser::new().map(PathBuf::from)
}

#[derive(Clone)]
struct EmptyOrBoolishValueParser(BoolishValueParser);

impl EmptyOrBoolishValueParser {
    fn new() -> Self {
        Self(BoolishValueParser::new())
    }
}

impl TypedValueParser for EmptyOrBoolishValueParser {
    type Value = bool;

    fn parse_ref(
        &self,
        cmd: &clap::Command,
        arg: Option<&clap::Arg>,
        value: &OsStr,
    ) -> Result<Self::Value, clap::Error> {
        if let Some(s) = value.to_str() {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Ok(false);
            }
            return self.0.parse_ref(cmd, arg, OsStr::new(trimmed));
        }
        self.0.parse_ref(cmd, arg, value)
    }

    fn possible_values(&self) -> Option<Box<dyn Iterator<Item = PossibleValue> + '_>> {
        self.0.possible_values()
    }
}

#[derive(Parser, Debug)]
#[command(
    name = "jj-server-daemon",
    about = "Local two-tier caching gRPC proxy daemon for jj-server"
)]
struct Args {
    /// Directory storing runtime discovery metadata (`daemon.json` and `daemon.stats.json`)
    #[arg(long, env = "JJ_SERVER_DAEMON_DIR", value_parser = permissive_path_parser())]
    state_dir: Option<PathBuf>,

    /// Unix domain socket path on Linux and macOS
    #[arg(long, env = "JJ_SERVER_DAEMON_SOCKET", value_parser = permissive_path_parser())]
    socket: Option<PathBuf>,

    /// Optional loopback TCP bind address (for example `127.0.0.1:0` or `127.0.0.1:50055`);
    /// TCP clients must send the secret recorded in `daemon.json`
    #[arg(long, env = "JJ_SERVER_DAEMON_LISTEN")]
    listen: Option<SocketAddr>,

    /// Local L2 content-addressed disk cache directory
    #[arg(long, env = "JJ_SERVER_CACHE_DIR", value_parser = permissive_path_parser())]
    cache_dir: Option<PathBuf>,

    /// Optional default upstream `jj-server` URL when callers omit `x-jj-server-upstream`
    #[arg(long, alias = "server", env = "JJ_SERVER_UPSTREAM")]
    upstream: Option<String>,

    /// Optional allowlist of permitted upstream `jj-server` origins (comma-separated or
    /// repeatable; `--upstream` is automatically included when set)
    #[arg(
        long = "allow-upstream",
        env = "JJ_SERVER_DAEMON_ALLOW_UPSTREAM",
        value_delimiter = ','
    )]
    allow_upstreams: Vec<String>,

    /// Maximum L1 in-memory object cache capacity in MiB
    #[arg(long, default_value_t = 256, env = "JJ_SERVER_DAEMON_MEMORY_MB")]
    memory_cache_mb: usize,

    /// Maximum L2 disk cache size in MiB before automatic background LRU eviction (`0` disables
    /// automatic L2 disk-quota LRU eviction while keeping L2 disk caching active; use
    /// `--disable-disk-cache` for true RAM-only mode)
    #[arg(
        long,
        default_value_t = DEFAULT_MAX_DISK_CACHE_MB,
        env = "JJ_SERVER_DAEMON_MAX_DISK_CACHE_MB"
    )]
    max_disk_cache_mb: u64,

    /// Disable the L2 disk cache completely (true RAM-only L1 mode: never creates `cache_dir` or
    /// writes L2 object, staging, or scope-marker files). Distinct from `--max-disk-cache-mb 0`,
    /// which keeps L2 disk caching enabled while disabling automatic background LRU eviction.
    #[arg(
        long,
        action = ArgAction::SetTrue,
        default_value_t = false,
        env = "JJ_SERVER_DISABLE_DISK_CACHE",
        value_parser = EmptyOrBoolishValueParser::new(),
    )]
    disable_disk_cache: bool,

    /// Idle shutdown timeout in seconds (`0` disables automatic idle exit)
    #[arg(
        long,
        alias = "idle-timeout",
        default_value_t = 1800,
        env = "JJ_SERVER_DAEMON_IDLE_SECS"
    )]
    idle_timeout_secs: u64,
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm =
            signal(SignalKind::terminate()).expect("SIGTERM signal handler should register");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn non_empty_path(path: Option<PathBuf>) -> Option<PathBuf> {
    path.filter(|p| {
        p.to_str()
            .map(|s| !s.trim().is_empty())
            .unwrap_or(!p.as_os_str().is_empty())
    })
}

fn non_empty_string(val: Option<String>) -> Option<String> {
    val.and_then(|s| {
        let trimmed = s.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_string())
    })
}

fn build_config(args: Args) -> DaemonConfig {
    let explicit_state_dir = non_empty_path(args.state_dir);
    let explicit_socket = non_empty_path(args.socket);
    let cache_dir = if args.disable_disk_cache {
        PathBuf::new()
    } else {
        non_empty_path(args.cache_dir).unwrap_or_else(default_daemon_cache_dir)
    };
    let listen_addr = if cfg!(unix) {
        args.listen
    } else {
        Some(
            args.listen
                .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 0))),
        )
    };

    // Legacy per-socket invocations (`--socket` without `--state-dir` and without `--listen`)
    // skip discovery files so ad-hoc daemons never collide with or clobber the user's primary
    // `daemon.json`, `daemon.stats.json`, or `daemon.instance.lock`.
    let write_discovery_files =
        explicit_state_dir.is_some() || explicit_socket.is_none() || listen_addr.is_some();
    let state_dir = if write_discovery_files {
        explicit_state_dir.unwrap_or_else(default_daemon_state_dir)
    } else {
        PathBuf::new()
    };
    let socket_path = if cfg!(unix) {
        Some(explicit_socket.unwrap_or_else(|| state_dir.join("daemon.sock")))
    } else {
        explicit_socket
    };

    DaemonConfig {
        state_dir,
        socket_path,
        listen_addr,
        cache_dir,
        default_upstream: non_empty_string(args.upstream),
        allowed_upstreams: args.allow_upstreams,
        memory_cache_mb: args.memory_cache_mb,
        max_disk_cache_mb: args.max_disk_cache_mb,
        disable_disk_cache: args.disable_disk_cache,
        idle_timeout_secs: args.idle_timeout_secs,
        write_discovery_files,
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let config = build_config(Args::parse());
    run_daemon(config, shutdown_signal()).await
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::sync::Mutex;

    use super::*;

    /// Serializes tests that read or temporarily mutate process environment variables parsed by
    /// `Args::try_parse_from`.
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    struct EnvVarGuard {
        key: &'static str,
        prev: Option<OsString>,
    }

    impl EnvVarGuard {
        fn set(key: &'static str, value: Option<&str>) -> Self {
            let prev = std::env::var_os(key);
            // SAFETY: All tests in this binary hold `ENV_LOCK` while mutating or reading env vars.
            unsafe {
                match value {
                    Some(v) => std::env::set_var(key, v),
                    None => std::env::remove_var(key),
                }
            }
            Self { key, prev }
        }
    }

    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            // SAFETY: All tests in this binary hold `ENV_LOCK` while mutating or reading env vars.
            unsafe {
                match &self.prev {
                    Some(v) => std::env::set_var(self.key, v),
                    None => std::env::remove_var(self.key),
                }
            }
        }
    }

    /// Keep in sync with `testutils::SANITIZED_DAEMON_ENV_VARS`.
    const DAEMON_ENV_VARS: [&str; 10] = [
        "JJ_SERVER_DAEMON_DIR",
        "JJ_SERVER_DAEMON_SOCKET",
        "JJ_SERVER_DAEMON_LISTEN",
        "JJ_SERVER_CACHE_DIR",
        "JJ_SERVER_UPSTREAM",
        "JJ_SERVER_DAEMON_ALLOW_UPSTREAM",
        "JJ_SERVER_DAEMON_MEMORY_MB",
        "JJ_SERVER_DAEMON_MAX_DISK_CACHE_MB",
        "JJ_SERVER_DISABLE_DISK_CACHE",
        "JJ_SERVER_DAEMON_IDLE_SECS",
    ];

    fn clear_daemon_env_vars() -> Vec<EnvVarGuard> {
        DAEMON_ENV_VARS
            .iter()
            .map(|&key| EnvVarGuard::set(key, None))
            .collect()
    }

    #[test]
    fn cli_accepts_legacy_server_and_idle_timeout_aliases() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _clean_env = clear_daemon_env_vars();

        let legacy = Args::try_parse_from([
            "jj-server-daemon",
            "--server",
            "http://127.0.0.1:8080",
            "--socket",
            "/tmp/test.sock",
            "--idle-timeout",
            "45",
        ])
        .expect("legacy flags should parse");
        assert_eq!(legacy.upstream.as_deref(), Some("http://127.0.0.1:8080"));
        assert_eq!(legacy.socket, Some(PathBuf::from("/tmp/test.sock")));
        assert_eq!(legacy.idle_timeout_secs, 45);
        assert!(!legacy.disable_disk_cache);

        let modern = Args::try_parse_from([
            "jj-server-daemon",
            "--upstream",
            "http://127.0.0.1:9090",
            "--idle-timeout-secs",
            "0",
            "--max-disk-cache-mb",
            "0",
        ])
        .expect("modern flags should parse");
        assert_eq!(modern.upstream.as_deref(), Some("http://127.0.0.1:9090"));
        assert_eq!(modern.idle_timeout_secs, 0);
        assert_eq!(modern.max_disk_cache_mb, 0);
        assert!(
            !modern.disable_disk_cache,
            "--max-disk-cache-mb 0 disables eviction without enabling RAM-only mode"
        );
        assert_eq!(legacy.max_disk_cache_mb, DEFAULT_MAX_DISK_CACHE_MB);
    }

    #[test]
    fn cli_accepts_disable_disk_cache_flag_and_env_var() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _clean_env = clear_daemon_env_vars();

        {
            let default_args =
                Args::try_parse_from(["jj-server-daemon"]).expect("default args should parse");
            assert!(!default_args.disable_disk_cache);
            assert!(!build_config(default_args).disable_disk_cache);

            let flag_args = Args::try_parse_from([
                "jj-server-daemon",
                "--disable-disk-cache",
                "--cache-dir",
                "/tmp/should-be-ignored",
            ])
            .expect("--disable-disk-cache flag should parse");
            assert!(flag_args.disable_disk_cache);
            let flag_cfg = build_config(flag_args);
            assert!(flag_cfg.disable_disk_cache);
            assert!(flag_cfg.cache_dir.as_os_str().is_empty());
        }

        for truthy in ["1", "true", "  true  ", "  1\t"] {
            let _env = EnvVarGuard::set("JJ_SERVER_DISABLE_DISK_CACHE", Some(truthy));
            let env_args = Args::try_parse_from(["jj-server-daemon"]).unwrap_or_else(|e| {
                panic!("JJ_SERVER_DISABLE_DISK_CACHE={truthy:?} should parse: {e}")
            });
            assert!(
                env_args.disable_disk_cache,
                "expected true for JJ_SERVER_DISABLE_DISK_CACHE={truthy:?}"
            );
            let env_cfg = build_config(env_args);
            assert!(env_cfg.disable_disk_cache);
            assert!(env_cfg.cache_dir.as_os_str().is_empty());
        }

        for falsy in ["0", "false", "", "   ", "\t\n", "  false "] {
            let _env = EnvVarGuard::set("JJ_SERVER_DISABLE_DISK_CACHE", Some(falsy));
            let env_args = Args::try_parse_from(["jj-server-daemon"]).unwrap_or_else(|e| {
                panic!("JJ_SERVER_DISABLE_DISK_CACHE={falsy:?} should parse: {e}")
            });
            assert!(
                !env_args.disable_disk_cache,
                "expected false for JJ_SERVER_DISABLE_DISK_CACHE={falsy:?}"
            );

            // Explicit CLI flag still overrides an empty or false env var.
            let cli_override = Args::try_parse_from(["jj-server-daemon", "--disable-disk-cache"])
                .expect("--disable-disk-cache should override falsy env var");
            assert!(cli_override.disable_disk_cache);
        }

        for invalid in ["invalid", "maybe", "2", "  bogus  "] {
            let _env = EnvVarGuard::set("JJ_SERVER_DISABLE_DISK_CACHE", Some(invalid));
            assert!(
                Args::try_parse_from(["jj-server-daemon"]).is_err(),
                "JJ_SERVER_DISABLE_DISK_CACHE={invalid:?} must be rejected"
            );
        }
    }

    #[test]
    fn build_config_filters_empty_paths_and_isolates_explicit_socket_mode() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _clean_env = clear_daemon_env_vars();
        let blank_args = Args::try_parse_from([
            "jj-server-daemon",
            "--state-dir",
            "   ",
            "--socket",
            "",
            "--cache-dir",
            "\t",
            "--upstream",
            "  ",
        ])
        .expect("blank path arguments should parse");
        let blank_cfg = build_config(blank_args);
        assert!(blank_cfg.write_discovery_files);
        assert_eq!(blank_cfg.state_dir, default_daemon_state_dir());
        assert_eq!(blank_cfg.cache_dir, default_daemon_cache_dir());
        assert_eq!(blank_cfg.default_upstream, None);
        #[cfg(unix)]
        assert_eq!(
            blank_cfg.socket_path,
            Some(default_daemon_state_dir().join("daemon.sock"))
        );

        let legacy_socket_args = Args::try_parse_from([
            "jj-server-daemon",
            "--state-dir",
            "",
            "--socket",
            "/tmp/adhoc.sock",
        ])
        .expect("explicit socket args should parse");
        let legacy_cfg = build_config(legacy_socket_args);
        #[cfg(unix)]
        {
            assert!(
                !legacy_cfg.write_discovery_files,
                "explicit --socket without --state-dir or --listen must skip discovery files"
            );
            assert!(legacy_cfg.state_dir.as_os_str().is_empty());
            assert_eq!(
                legacy_cfg.socket_path,
                Some(PathBuf::from("/tmp/adhoc.sock"))
            );
        }

        let explicit_both_args = Args::try_parse_from([
            "jj-server-daemon",
            "--state-dir",
            "/tmp/custom-state",
            "--socket",
            "/tmp/adhoc.sock",
        ])
        .expect("explicit state-dir + socket args should parse");
        let explicit_both = build_config(explicit_both_args);
        assert!(explicit_both.write_discovery_files);
        assert_eq!(explicit_both.state_dir, PathBuf::from("/tmp/custom-state"));
        assert_eq!(
            explicit_both.socket_path,
            Some(PathBuf::from("/tmp/adhoc.sock"))
        );

        let socket_with_tcp_args = Args::try_parse_from([
            "jj-server-daemon",
            "--socket",
            "/tmp/adhoc.sock",
            "--listen",
            "127.0.0.1:0",
        ])
        .expect("socket + listen args should parse");
        let socket_with_tcp = build_config(socket_with_tcp_args);
        assert!(
            socket_with_tcp.write_discovery_files,
            "TCP listener needs daemon.json to publish its secret"
        );
    }

    #[test]
    fn disable_disk_cache_decouples_state_dir_from_jj_server_cache_dir() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _clean_env = clear_daemon_env_vars();
        let _xdg_runtime = EnvVarGuard::set("XDG_RUNTIME_DIR", None);
        let _cache_env = EnvVarGuard::set("JJ_SERVER_CACHE_DIR", Some("/tmp/forbidden-cache"));

        {
            let _xdg_cache = EnvVarGuard::set("XDG_CACHE_HOME", Some("/tmp/xdg-cache-home"));
            let expected_state_dir = PathBuf::from("/tmp/xdg-cache-home/jj-server/run");

            let ram_only = build_config(
                Args::try_parse_from(["jj-server-daemon", "--disable-disk-cache"])
                    .expect("--disable-disk-cache should parse"),
            );
            assert!(ram_only.disable_disk_cache);
            assert!(
                ram_only.cache_dir.as_os_str().is_empty(),
                "RAM-only mode must clear cache_dir even when JJ_SERVER_CACHE_DIR is set"
            );
            assert_eq!(ram_only.state_dir, expected_state_dir);
            assert!(
                !ram_only.state_dir.starts_with("/tmp/forbidden-cache"),
                "state_dir must never fall back under JJ_SERVER_CACHE_DIR: {:?}",
                ram_only.state_dir
            );
            #[cfg(unix)]
            assert_eq!(
                ram_only.socket_path,
                Some(expected_state_dir.join("daemon.sock"))
            );

            // With disk cache enabled, `cache_dir` still honors `JJ_SERVER_CACHE_DIR` while
            // `state_dir` stays decoupled under `XDG_CACHE_HOME/jj-server/run`.
            let disk_enabled = build_config(
                Args::try_parse_from(["jj-server-daemon"]).expect("default args should parse"),
            );
            assert!(!disk_enabled.disable_disk_cache);
            assert_eq!(
                disk_enabled.cache_dir,
                PathBuf::from("/tmp/forbidden-cache")
            );
            assert_eq!(disk_enabled.state_dir, expected_state_dir);
        }

        {
            // When `XDG_CACHE_HOME` is also unset, fallback resolves under `$HOME/.cache`
            // and still never under `JJ_SERVER_CACHE_DIR`.
            let _xdg_cache = EnvVarGuard::set("XDG_CACHE_HOME", None);
            let ram_only = build_config(
                Args::try_parse_from(["jj-server-daemon", "--disable-disk-cache"])
                    .expect("--disable-disk-cache should parse"),
            );
            assert!(ram_only.cache_dir.as_os_str().is_empty());
            assert_eq!(ram_only.state_dir, default_daemon_state_dir());
            assert!(
                !ram_only.state_dir.starts_with("/tmp/forbidden-cache"),
                "HOME fallback state_dir must never fall back under JJ_SERVER_CACHE_DIR: {:?}",
                ram_only.state_dir
            );
        }

        {
            // Legacy `--socket` + `--disable-disk-cache` clears both `state_dir` and `cache_dir`.
            let legacy_ram_only = build_config(
                Args::try_parse_from([
                    "jj-server-daemon",
                    "--socket",
                    "/tmp/adhoc.sock",
                    "--disable-disk-cache",
                ])
                .expect("legacy socket + disable-disk-cache should parse"),
            );
            assert!(legacy_ram_only.disable_disk_cache);
            assert!(legacy_ram_only.cache_dir.as_os_str().is_empty());
            #[cfg(unix)]
            {
                assert!(!legacy_ram_only.write_discovery_files);
                assert!(legacy_ram_only.state_dir.as_os_str().is_empty());
                assert_eq!(
                    legacy_ram_only.socket_path,
                    Some(PathBuf::from("/tmp/adhoc.sock"))
                );
            }
        }
    }
}
