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

//! PostgreSQL connection pool configuration, checkout, and retryable transaction runner.
//!
//! # Concurrency and Merge Invariants
//! Configures bounded `deadpool-postgres` wait, create, and recycle timeouts plus per-connection
//! session defaults (`statement_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout`,
//! `default_transaction_isolation = 'read committed'`) via `post_create`, starts every mutable
//! transaction with explicit `IsolationLevel::ReadCommitted`, and retries serialization failures
//! (`40001`) and deadlocks (`40P01`) with exponential backoff and jitter, returning pooled
//! connections before sleeping.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use deadpool_postgres::{Hook, HookError, Object, Timeouts, Transaction as PoolTransaction};
use tokio::sync::Semaphore;
use tokio_postgres::error::SqlState;
use tokio_postgres::{IsolationLevel, NoTls, Transaction};

use super::codec::{is_retryable_pg_error, map_pg_err, map_pg_err_with_tx_timeout, map_pool_err};
use super::{PgCancelTls, PostgresMetadataStore};
use crate::store::{StoreError, StoreResult};

pub(super) const POOL_WAIT_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) const POOL_CREATE_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) const POOL_RECYCLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Default per-connection `statement_timeout` applied via `post_create` (`60s`). Per-transaction
/// `SET LOCAL statement_timeout` tightens below this cap when an active RPC deadline is shorter
/// than `SESSION_STATEMENT_TIMEOUT - STATEMENT_TIMEOUT_SLACK` and never loosens past it.
pub(super) const SESSION_STATEMENT_TIMEOUT: Duration = Duration::from_secs(60);

/// Slack window below [`SESSION_STATEMENT_TIMEOUT`] within which `SET LOCAL statement_timeout`
/// is skipped. Default 60s RPC deadlines arrive at a transaction with ~59.99s remaining;
/// skipping `SET LOCAL` within this window eliminates a per-transaction round trip while
/// `tokio::time::timeout` still enforces the exact RPC deadline client-side.
pub(super) const STATEMENT_TIMEOUT_SLACK: Duration = Duration::from_secs(5);

/// Session defaults applied to every newly created pooled connection so stuck statements,
/// `FOR NO KEY UPDATE` lock waits, and idle-in-transaction sessions cannot pin cluster-wide
/// `pg_snapshot_xmin` or starve pool capacity, and autocommit CTEs run under `READ COMMITTED`
/// even when the database or role defaults to `serializable`.
///
/// Behind a transaction-mode connection pooler, session-level `SET` defaults (including
/// `default_transaction_isolation = 'read committed'`) are lost across transactions unless the
/// pooler tracks session parameters or the server/role already defaults to `READ COMMITTED`.
pub(super) const SESSION_TIMEOUTS_SQL: &str = "\
SET statement_timeout = '60s'; \
SET lock_timeout = '10s'; \
SET idle_in_transaction_session_timeout = '30s'; \
SET default_transaction_isolation = 'read committed';";

const MAX_TX_ATTEMPTS: usize = 5;

const TX_RETRY_BASE_DELAY_MS: u64 = 10;

pub(super) const MAX_ROLLBACK_WAIT: Duration = Duration::from_secs(2);

const CANCEL_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) const MAX_CONCURRENT_CANCEL_REQUESTS: usize = 8;

pub(super) fn default_pool_timeouts() -> Timeouts {
    Timeouts {
        wait: Some(POOL_WAIT_TIMEOUT),
        create: Some(POOL_CREATE_TIMEOUT),
        recycle: Some(POOL_RECYCLE_TIMEOUT),
    }
}

pub(super) fn session_timeouts_post_create_hook() -> Hook {
    // `deadpool` `timeouts.create` only wraps `Manager::create` and does not cover `post_create`
    // hooks, so bound the session-setup round-trip explicitly with `POOL_CREATE_TIMEOUT`.
    Hook::async_fn(|client, _metrics| {
        Box::pin(async move {
            match tokio::time::timeout(
                POOL_CREATE_TIMEOUT,
                client.batch_execute(SESSION_TIMEOUTS_SQL),
            )
            .await
            {
                Ok(Ok(())) => Ok(()),
                Ok(Err(err)) => Err(HookError::Backend(err)),
                Err(_elapsed) => Err(HookError::message(
                    "timed out configuring PostgreSQL session timeouts",
                )),
            }
        })
    })
}

/// RAII guard for a checked-out pooled PostgreSQL connection.
///
/// Because `PostgresMetadataStore` uses `RecyclingMethod::Fast` (which only checks
/// `client.is_closed()`), cancelling an in-flight query or transaction via
/// `tokio::time::timeout` or gRPC disconnect would otherwise return a dirty/busy or
/// open-transaction connection to `deadpool`. Dropping this guard without calling
/// [`EvictOnIncomplete::mark_clean`] evicts the connection with `Object::take` and, when
/// `cancel_on_drop` is armed, issues a best-effort server-side PostgreSQL `CancelRequest`.
pub(super) struct EvictOnIncomplete {
    client: Option<Object>,
    cancel_tls: PgCancelTls,
    cancel_limiter: Arc<Semaphore>,
    cancel_on_drop: bool,
}

impl EvictOnIncomplete {
    pub(super) fn new(
        client: Object,
        cancel_tls: PgCancelTls,
        cancel_limiter: Arc<Semaphore>,
    ) -> Self {
        Self {
            client: Some(client),
            cancel_tls,
            cancel_limiter,
            cancel_on_drop: false,
        }
    }

    pub(super) fn client(&self) -> &Object {
        self.client
            .as_ref()
            .expect("pooled PostgreSQL client still held")
    }

    pub(super) fn client_mut(&mut self) -> &mut Object {
        self.client
            .as_mut()
            .expect("pooled PostgreSQL client still held")
    }

    /// Checks whether the active RPC deadline has already expired before issuing a query.
    /// If expired, returns the untouched connection to the pool and fails fast;
    /// otherwise arms server-side query cancellation on drop.
    pub(super) fn arm_for_query(&mut self, op_name: &'static str) -> StoreResult<()> {
        if crate::resilience::remaining_rpc_deadline().is_some_and(|rem| rem.is_zero()) {
            self.mark_clean();
            return Err(StoreError::DeadlineExceeded(format!(
                "gRPC deadline expired before {op_name}"
            )));
        }
        self.cancel_on_drop = true;
        Ok(())
    }

    pub(super) fn arm_cancel_on_drop(&mut self) {
        self.cancel_on_drop = true;
    }

    pub(super) fn disarm_cancel_on_drop(&mut self) {
        self.cancel_on_drop = false;
    }

    /// Prepares (or retrieves from `deadpool-postgres`'s per-connection statement cache) a static
    /// SQL statement while preserving RPC-deadline and cancel-on-drop connection hygiene.
    ///
    /// Transaction-mode connection poolers must enable prepared-statement support (for example,
    /// PgBouncer 1.21+ with `max_prepared_statements > 0`); otherwise use direct connections or
    /// session-mode pooling.
    pub(super) async fn prepare_cached(
        &mut self,
        sql: &'static str,
    ) -> StoreResult<tokio_postgres::Statement> {
        self.arm_for_query("PostgreSQL prepare")?;
        match run_pg_bounded("PostgreSQL prepare", self.client().prepare_cached(sql)).await? {
            Ok(stmt) => {
                self.disarm_cancel_on_drop();
                Ok(stmt)
            }
            Err(err) => {
                self.mark_clean_if_db_error(&err);
                Err(map_pg_err(err))
            }
        }
    }

    /// Returns the connection to `deadpool` when dropped.
    pub(super) fn mark_clean(&mut self) {
        self.cancel_on_drop = false;
        let _ = self.client.take();
    }

    /// Marks the connection clean only when `res` succeeded or returned a healthy server-side
    /// PostgreSQL error. Transport failures and stale-statement errors leave the connection armed
    /// for eviction without a `CancelRequest`.
    pub(super) fn mark_clean_if_healthy<T>(&mut self, res: &Result<T, tokio_postgres::Error>) {
        self.cancel_on_drop = false;
        if is_healthy_pg_result(res) {
            self.mark_clean();
        }
    }

    /// Disarms query cancellation and returns the connection to the pool iff `err` is a healthy
    /// server-side SQL error. Transport failures and stale-statement errors evict the connection.
    pub(super) fn mark_clean_if_db_error(&mut self, err: &tokio_postgres::Error) {
        self.cancel_on_drop = false;
        if is_healthy_pg_error(err) {
            self.mark_clean();
        }
    }

    /// Finalizes a checked-out connection after a transaction finishes according to `outcome`.
    pub(super) fn finish_tx(&mut self, outcome: RollbackOutcome) {
        match outcome {
            RollbackOutcome::Clean => self.mark_clean(),
            RollbackOutcome::EvictOnly => self.disarm_cancel_on_drop(),
            RollbackOutcome::CancelAndEvict => {}
        }
    }
}

/// Disposition for a pooled PostgreSQL connection when exiting a transaction scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RollbackOutcome {
    /// Commit or rollback succeeded (or PostgreSQL returned a server-side SQL error while
    /// leaving the connection healthy); return to the pool.
    Clean,
    /// No query is currently in flight (deadline expired before issuing rollback, or the
    /// transaction/rollback/commit completed with a transport error); evict the connection
    /// without spawning a futile server-side `CancelRequest`.
    EvictOnly,
    /// A statement or rollback timed out in flight; evict the connection and issue a
    /// best-effort server-side `CancelRequest`.
    CancelAndEvict,
}

/// Returns `true` when `code` leaves the pooled connection's session and prepared-statement cache
/// intact. SQLSTATEs indicating a stale statement cache, binary protocol mismatch, or connection
/// exception (`26000`, `0A000`, `42P05`, `22P03`, and class `08*`) return `false` so the
/// connection is evicted instead of poisoning the pool.
pub(super) fn is_healthy_pg_sqlstate(code: &SqlState) -> bool {
    if code.code().starts_with("08") {
        return false;
    }
    !matches!(
        *code,
        SqlState::INVALID_SQL_STATEMENT_NAME
            | SqlState::FEATURE_NOT_SUPPORTED
            | SqlState::DUPLICATE_PSTATEMENT
            | SqlState::INVALID_BINARY_REPRESENTATION
    )
}

/// Returns `true` when `err` is a server-side SQL error that leaves the pooled connection usable.
pub(super) fn is_healthy_pg_error(err: &tokio_postgres::Error) -> bool {
    let Some(db_err) = err.as_db_error() else {
        return false;
    };
    is_healthy_pg_sqlstate(db_err.code())
}

/// Rolls back `tx` if `err` left the connection healthy, or drops `tx` and marks the connection
/// for eviction on transport, protocol, or stale-statement errors.
pub(super) async fn finish_failed_tx(
    tx: deadpool_postgres::Transaction<'_>,
    err: &tokio_postgres::Error,
) -> RollbackOutcome {
    if is_healthy_pg_error(err) {
        rollback_with_deadline(tx).await
    } else {
        drop(tx);
        RollbackOutcome::EvictOnly
    }
}

pub(super) fn is_healthy_pg_result<T>(res: &Result<T, tokio_postgres::Error>) -> bool {
    match res {
        Ok(_) => true,
        Err(err) => is_healthy_pg_error(err),
    }
}

/// Spawns a bounded, best-effort detached PostgreSQL `CancelRequest` task under `limiter`.
/// Skips spawning when `limiter` is saturated because closing the evicted connection already
/// terminates the backend session and avoids piling up sockets during a timeout storm.
pub(super) fn spawn_bounded_cancel_request<F, E>(
    limiter: &Arc<Semaphore>,
    timeout: Duration,
    cancel_fut: F,
) -> bool
where
    F: Future<Output = Result<(), E>> + Send + 'static,
    E: std::fmt::Display,
{
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return false;
    };
    let Ok(permit) = Arc::clone(limiter).try_acquire_owned() else {
        tracing::debug!(
            "Skipping best-effort PostgreSQL query cancel: concurrent cancel limit reached"
        );
        return false;
    };
    handle.spawn(async move {
        let _permit = permit;
        match tokio::time::timeout(timeout, cancel_fut).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                tracing::debug!(
                    error = %err,
                    "Best-effort PostgreSQL query cancel failed"
                );
            }
            Err(_) => {
                tracing::debug!("Best-effort PostgreSQL query cancel timed out");
            }
        }
    });
    true
}

impl Drop for EvictOnIncomplete {
    fn drop(&mut self) {
        if let Some(client) = self.client.take() {
            if self.cancel_on_drop {
                let cancel_token = client.cancel_token();
                let cancel_tls = self.cancel_tls.clone();
                spawn_bounded_cancel_request(
                    &self.cancel_limiter,
                    CANCEL_REQUEST_TIMEOUT,
                    async move {
                        match cancel_tls {
                            PgCancelTls::NoTls => cancel_token.cancel_query(NoTls).await,
                            PgCancelTls::Rustls(tls) => cancel_token.cancel_query(tls).await,
                        }
                    },
                );
            }
            let _ = deadpool_postgres::Object::take(client);
        }
    }
}

/// Runs a `tokio-postgres` future bounded by [`crate::resilience::remaining_rpc_deadline`],
/// returning `Err(StoreError::DeadlineExceeded)` on timeout without masking `tokio_postgres::Error`.
pub(super) async fn run_pg_bounded<T, Fut>(
    op_name: &'static str,
    fut: Fut,
) -> StoreResult<Result<T, tokio_postgres::Error>>
where
    Fut: Future<Output = Result<T, tokio_postgres::Error>>,
{
    match crate::resilience::remaining_rpc_deadline() {
        Some(rem) if rem.is_zero() => Err(StoreError::DeadlineExceeded(format!(
            "gRPC deadline expired before {op_name}"
        ))),
        Some(rem) => match tokio::time::timeout(rem, fut).await {
            Ok(res) => Ok(res),
            Err(_) => Err(StoreError::DeadlineExceeded(format!(
                "gRPC deadline exceeded during {op_name}"
            ))),
        },
        None => Ok(fut.await),
    }
}

/// Rolls back `tx` within `min(remaining_rpc_deadline, MAX_ROLLBACK_WAIT)`. Returns
/// [`RollbackOutcome::Clean`] when rollback succeeded, [`RollbackOutcome::EvictOnly`]
/// when rollback was skipped on an already-expired deadline or completed with an error, and
/// [`RollbackOutcome::CancelAndEvict`] when rollback timed out in flight.
pub(super) async fn rollback_with_deadline(
    tx: deadpool_postgres::Transaction<'_>,
) -> RollbackOutcome {
    let budget = match crate::resilience::remaining_rpc_deadline() {
        Some(rem) if rem.is_zero() => return RollbackOutcome::EvictOnly,
        Some(rem) => rem.min(MAX_ROLLBACK_WAIT),
        None => MAX_ROLLBACK_WAIT,
    };
    match tokio::time::timeout(budget, tx.rollback()).await {
        Ok(Ok(())) => RollbackOutcome::Clean,
        Ok(Err(_)) => RollbackOutcome::EvictOnly,
        Err(_) => RollbackOutcome::CancelAndEvict,
    }
}

/// Converts a positive remaining RPC deadline into a PostgreSQL `statement_timeout`
/// value in milliseconds clamped to `1..=i32::MAX`. Sub-millisecond positive durations
/// round up to `1ms` because PostgreSQL treats `0ms` as unlimited.
pub(super) fn pg_statement_timeout_ms(remaining: Duration) -> u64 {
    let millis = remaining.as_millis();
    if millis == 0 {
        1
    } else {
        millis.min(i32::MAX as u128) as u64
    }
}

/// Returns `true` when `remaining` is materially tighter than [`SESSION_STATEMENT_TIMEOUT`]
/// (beyond [`STATEMENT_TIMEOUT_SLACK`]) and warrants a per-transaction
/// `SET LOCAL statement_timeout` round trip.
pub(super) fn should_tighten_statement_timeout(remaining: Duration) -> bool {
    remaining.saturating_add(STATEMENT_TIMEOUT_SLACK) < SESSION_STATEMENT_TIMEOUT
}

/// Tightens `SET LOCAL statement_timeout` for the active transaction when `remaining` is
/// materially shorter than [`SESSION_STATEMENT_TIMEOUT`]. Returns `Ok(true)` when a tighter
/// local timeout was applied (automatically reverted to the 60s session default on commit or
/// rollback), or `Ok(false)` when the session default is already within
/// [`STATEMENT_TIMEOUT_SLACK`] (or tighter).
pub(super) async fn apply_tx_statement_timeout(
    tx: &Transaction<'_>,
    remaining: Duration,
) -> Result<bool, tokio_postgres::Error> {
    if !should_tighten_statement_timeout(remaining) {
        return Ok(false);
    }
    let timeout_ms = pg_statement_timeout_ms(remaining);
    let sql = format!("SET LOCAL statement_timeout = '{timeout_ms}ms'");
    // `batch_execute` uses the simple query protocol so varying millisecond values do not
    // churn prepared statements on the pooled connection.
    tx.batch_execute(&sql).await?;
    Ok(true)
}

impl PostgresMetadataStore {
    pub(super) async fn get_client(&self) -> StoreResult<Object> {
        match crate::resilience::remaining_rpc_deadline() {
            Some(rem) if rem.is_zero() => Err(StoreError::DeadlineExceeded(
                "gRPC deadline expired before acquiring PostgreSQL connection".to_string(),
            )),
            Some(rem) => match tokio::time::timeout(rem, self.pool.get()).await {
                Ok(res) => res.map_err(map_pool_err),
                Err(_) => Err(StoreError::DeadlineExceeded(
                    "gRPC deadline exceeded waiting for PostgreSQL connection".to_string(),
                )),
            },
            None => self.pool.get().await.map_err(map_pool_err),
        }
    }

    pub(super) async fn checkout_guarded_client(&self) -> StoreResult<EvictOnIncomplete> {
        Ok(EvictOnIncomplete::new(
            self.get_client().await?,
            self.cancel_tls.clone(),
            Arc::clone(&self.cancel_limiter),
        ))
    }

    pub(super) async fn run_tx_with_retry<T, F>(&self, mut op: F) -> StoreResult<T>
    where
        F: for<'a, 'b> FnMut(
            &'a PoolTransaction<'b>,
        ) -> Pin<
            Box<dyn Future<Output = Result<StoreResult<T>, tokio_postgres::Error>> + Send + 'a>,
        >,
    {
        for attempt in 0..MAX_TX_ATTEMPTS {
            if crate::resilience::remaining_rpc_deadline().is_some_and(|rem| rem.is_zero()) {
                return Err(StoreError::DeadlineExceeded(
                    "gRPC deadline expired before starting PostgreSQL transaction".to_string(),
                ));
            }
            let retry_allowed = attempt + 1 < MAX_TX_ATTEMPTS;
            let outcome: Option<StoreResult<T>> = {
                let mut conn = self.checkout_guarded_client().await?;
                let (outcome, finish) = 'tx_attempt: {
                    let tx_res = match crate::resilience::remaining_rpc_deadline() {
                        Some(rem) if rem.is_zero() => {
                            conn.mark_clean();
                            return Err(StoreError::DeadlineExceeded(
                                "gRPC deadline expired after acquiring PostgreSQL connection"
                                    .to_string(),
                            ));
                        }
                        Some(rem) => {
                            conn.arm_cancel_on_drop();
                            match tokio::time::timeout(
                                rem,
                                conn.client_mut()
                                    .build_transaction()
                                    .isolation_level(IsolationLevel::ReadCommitted)
                                    .start(),
                            )
                            .await
                            {
                                Ok(res) => res,
                                Err(_) => {
                                    // `conn` drops without `mark_clean()`, issuing a best-effort
                                    // server-side cancel and evicting the connection via
                                    // `Object::take` because `BEGIN` may already be queued on the wire.
                                    return Err(StoreError::DeadlineExceeded(
                                        "gRPC deadline exceeded starting PostgreSQL transaction"
                                            .to_string(),
                                    ));
                                }
                            }
                        }
                        None => {
                            conn.arm_cancel_on_drop();
                            conn.client_mut()
                                .build_transaction()
                                .isolation_level(IsolationLevel::ReadCommitted)
                                .start()
                                .await
                        }
                    };
                    match tx_res {
                        Ok(tx) => {
                            let (op_res, rpc_timeout_applied) =
                                match crate::resilience::remaining_rpc_deadline() {
                                    Some(rem) if rem.is_zero() => {
                                        drop(tx);
                                        break 'tx_attempt (
                                            Some(Err(StoreError::DeadlineExceeded(
                                                "gRPC deadline expired before running PostgreSQL transaction"
                                                    .to_string(),
                                            ))),
                                            RollbackOutcome::EvictOnly,
                                        );
                                    }
                                    Some(rem) => {
                                        let mut tightened = false;
                                        let exec_fut = async {
                                            tightened =
                                                apply_tx_statement_timeout(&tx, rem).await?;
                                            op(&tx).await
                                        };
                                        match tokio::time::timeout(rem, exec_fut).await {
                                            Ok(res) => (res, tightened),
                                            Err(_) => {
                                                drop(tx);
                                                return Err(StoreError::DeadlineExceeded(
                                                    "gRPC deadline exceeded during PostgreSQL transaction"
                                                        .to_string(),
                                                ));
                                            }
                                        }
                                    }
                                    None => (op(&tx).await, false),
                                };
                            match op_res {
                                Ok(Ok(val)) => {
                                    let commit_res = match crate::resilience::remaining_rpc_deadline(
                                    ) {
                                        Some(rem) if rem.is_zero() => {
                                            drop(tx);
                                            break 'tx_attempt (
                                                Some(Err(StoreError::DeadlineExceeded(
                                                    "gRPC deadline expired before committing PostgreSQL transaction"
                                                        .to_string(),
                                                ))),
                                                RollbackOutcome::EvictOnly,
                                            );
                                        }
                                        Some(rem) => {
                                            // Timing out while awaiting `COMMIT` leaves the outcome
                                            // unknown: PostgreSQL may still commit after `tx` is
                                            // dropped, so callers treat `DEADLINE_EXCEEDED` on
                                            // mutating/CAS RPCs as ambiguous (check state or retry
                                            // idempotently).
                                            match tokio::time::timeout(rem, tx.commit()).await {
                                                Ok(res) => res,
                                                Err(_) => {
                                                    return Err(StoreError::DeadlineExceeded(
                                                        "gRPC deadline exceeded committing PostgreSQL transaction"
                                                            .to_string(),
                                                    ));
                                                }
                                            }
                                        }
                                        None => tx.commit().await,
                                    };
                                    match commit_res {
                                        Ok(()) => (Some(Ok(val)), RollbackOutcome::Clean),
                                        Err(err)
                                            if is_retryable_pg_error(&err) && retry_allowed =>
                                        {
                                            let finish = if is_healthy_pg_error(&err) {
                                                RollbackOutcome::Clean
                                            } else {
                                                RollbackOutcome::EvictOnly
                                            };
                                            (None, finish)
                                        }
                                        Err(err) => {
                                            let finish = if is_healthy_pg_error(&err) {
                                                RollbackOutcome::Clean
                                            } else {
                                                RollbackOutcome::EvictOnly
                                            };
                                            (
                                                Some(Err(map_pg_err_with_tx_timeout(
                                                    err,
                                                    rpc_timeout_applied,
                                                ))),
                                                finish,
                                            )
                                        }
                                    }
                                }
                                Ok(Err(store_err)) => {
                                    let finish = rollback_with_deadline(tx).await;
                                    (Some(Err(store_err)), finish)
                                }
                                Err(err) if is_retryable_pg_error(&err) && retry_allowed => {
                                    let finish = finish_failed_tx(tx, &err).await;
                                    (None, finish)
                                }
                                Err(err) => {
                                    let finish = finish_failed_tx(tx, &err).await;
                                    (
                                        Some(Err(map_pg_err_with_tx_timeout(
                                            err,
                                            rpc_timeout_applied,
                                        ))),
                                        finish,
                                    )
                                }
                            }
                        }
                        Err(err) if is_retryable_pg_error(&err) && retry_allowed => {
                            let finish = if is_healthy_pg_error(&err) {
                                RollbackOutcome::Clean
                            } else {
                                RollbackOutcome::EvictOnly
                            };
                            (None, finish)
                        }
                        Err(err) => {
                            let finish = if is_healthy_pg_error(&err) {
                                RollbackOutcome::Clean
                            } else {
                                RollbackOutcome::EvictOnly
                            };
                            (Some(Err(map_pg_err(err))), finish)
                        }
                    }
                };
                conn.finish_tx(finish);
                outcome
            };
            // `tx` and `client` are returned (or evicted) before sleeping on retry.
            match outcome {
                Some(result) => return result,
                None => self.record_tx_retry(attempt).await?,
            }
        }
        Err(StoreError::Unavailable(
            "PostgreSQL transaction failed after maximum retry attempts".to_string(),
        ))
    }

    async fn record_tx_retry(&self, attempt: usize) -> StoreResult<()> {
        sleep_tx_retry_backoff(self.tx_retries.as_deref(), attempt).await
    }
}

pub(super) async fn sleep_tx_retry_backoff(
    tx_retries: Option<&AtomicU64>,
    attempt: usize,
) -> StoreResult<()> {
    let base_ms = TX_RETRY_BASE_DELAY_MS.saturating_mul(1u64 << attempt.min(6));
    let jitter_ms = rand::random::<u64>() % base_ms.max(1);
    let delay = Duration::from_millis(base_ms + jitter_ms);
    if let Some(rem) = crate::resilience::remaining_rpc_deadline()
        && rem <= delay
    {
        return Err(StoreError::DeadlineExceeded(
            "gRPC deadline insufficient for PostgreSQL transaction retry backoff".to_string(),
        ));
    }
    if let Some(counter) = tx_retries {
        counter.fetch_add(1, Ordering::Relaxed);
    }
    tokio::time::sleep(delay).await;
    Ok(())
}
