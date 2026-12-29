//! PostgreSQL persistence for Compute-owned runtime operation tasks.

use sdkwork_compute_service::lifecycle_task::{
    RuntimeOperationTask, RuntimeOperationTaskClaim, RuntimeOperationTaskState,
};
use sdkwork_compute_service::runtime_provider::{
    validate_runtime_operation_observation, RuntimeObservedState, RuntimeOperation,
    RuntimeOperationObservation, RuntimeOperationOutcome, RuntimeOperationRequest,
    RuntimeProviderError,
};
use sdkwork_database_id::IdGenerator;
use sqlx::{PgPool, Row};

use crate::{ComputeRepositoryError, RepoResult};

const TASK_COLUMNS: &str = "tenant_id, operation_id, task_id, request_json, state, observation_json, failure_code, failure_operation, lease_generation, attempts, worker_id, (EXTRACT(EPOCH FROM lease_expires_at) * 1000)::BIGINT AS lease_expires_at_unix_ms";
const TASK_RETURNING_COLUMNS: &str = "task.tenant_id, task.operation_id, task.task_id, task.request_json, task.state, task.observation_json, task.failure_code, task.failure_operation, task.lease_generation, task.attempts, task.worker_id, (EXTRACT(EPOCH FROM task.lease_expires_at) * 1000)::BIGINT AS lease_expires_at_unix_ms";

pub(crate) async fn find_by_identity_tx(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    tenant_id: &str,
    operation_id: &str,
    idempotency_key: &str,
) -> RepoResult<Option<RuntimeOperationTask>> {
    let rows = sqlx::query(&format!(
        "SELECT {TASK_COLUMNS} FROM compute_runtime_operation_task WHERE tenant_id = $1 AND (operation_id = $2 OR idempotency_key = $3) FOR UPDATE"
    ))
    .bind(tenant_id)
    .bind(operation_id)
    .bind(idempotency_key)
    .fetch_all(&mut **transaction)
    .await?;
    if rows.len() > 1 {
        return Err(invalid_task_data(
            "runtime task operation/idempotency uniqueness invariant violated",
        ));
    }
    rows.into_iter().next().map(row_to_task).transpose()
}

pub(crate) async fn insert_new_tx(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    id_generator: &dyn IdGenerator,
    request: &RuntimeOperationRequest,
) -> RepoResult<RuntimeOperationTask> {
    let id = id_generator
        .next_id()
        .map_err(|error| ComputeRepositoryError::IdProviderFailure(error.to_string()))?
        .parse::<i64>()
        .map_err(|error| ComputeRepositoryError::IdProviderFailure(error.to_string()))?;
    let request_json = serde_json::to_value(request)
        .map_err(|error| ComputeRepositoryError::SerializationFailure(error.to_string()))?;
    let row = sqlx::query(&format!(
        "INSERT INTO compute_runtime_operation_task (id, tenant_id, operation_id, idempotency_key, task_id, instance_id, node_id, request_json, state, lease_generation, attempts, deadline_at, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'queued', 0, 0, to_timestamp($9::DOUBLE PRECISION / 1000), clock_timestamp(), clock_timestamp()) RETURNING {TASK_RETURNING_COLUMNS}"
    ))
    .bind(id)
    .bind(&request.context.tenant_id)
    .bind(&request.context.operation_id)
    .bind(&request.context.idempotency_key)
    .bind(&request.context.task_id)
    .bind(&request.instance_id)
    .bind(&request.node_id)
    .bind(request_json)
    .bind(request.context.deadline_unix_ms)
    .fetch_one(&mut **transaction)
    .await?;
    row_to_task(row)
}

pub async fn enqueue(
    pool: &PgPool,
    id_generator: &dyn IdGenerator,
    request: &RuntimeOperationRequest,
) -> RepoResult<RuntimeOperationTask> {
    let tenant_id = &request.context.tenant_id;
    let operation_id = &request.context.operation_id;
    let idempotency_key = &request.context.idempotency_key;
    if let Some(existing) = find_by_identity(pool, tenant_id, operation_id, idempotency_key).await?
    {
        return if existing.request == *request {
            Ok(existing)
        } else {
            Err(ComputeRepositoryError::IdempotencyConflict)
        };
    }

    let id = id_generator
        .next_id()
        .map_err(|error| ComputeRepositoryError::IdProviderFailure(error.to_string()))?
        .parse::<i64>()
        .map_err(|error| ComputeRepositoryError::IdProviderFailure(error.to_string()))?;
    let request_json = serde_json::to_value(request)
        .map_err(|error| ComputeRepositoryError::SerializationFailure(error.to_string()))?;
    let mut transaction = pool.begin().await?;
    let inserted = sqlx::query(
        "INSERT INTO compute_runtime_operation_task (id, tenant_id, operation_id, idempotency_key, task_id, instance_id, node_id, request_json, state, lease_generation, attempts, deadline_at, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'queued', 0, 0, to_timestamp($9::DOUBLE PRECISION / 1000), clock_timestamp(), clock_timestamp()) ON CONFLICT DO NOTHING",
    )
    .bind(id)
    .bind(tenant_id)
    .bind(operation_id)
    .bind(idempotency_key)
    .bind(&request.context.task_id)
    .bind(&request.instance_id)
    .bind(&request.node_id)
    .bind(request_json)
    .bind(request.context.deadline_unix_ms)
    .execute(&mut *transaction)
    .await?;

    if inserted.rows_affected() == 0 {
        let existing =
            select_by_identity(&mut transaction, tenant_id, operation_id, idempotency_key).await?;
        let Some(existing) = existing else {
            return Err(ComputeRepositoryError::IdempotencyConflict);
        };
        if existing.request != *request {
            return Err(ComputeRepositoryError::IdempotencyConflict);
        }
        transaction.commit().await?;
        return Ok(existing);
    }

    transaction.commit().await?;
    get(pool, tenant_id, operation_id)
        .await?
        .ok_or_else(|| invalid_task_data("inserted runtime operation could not be read"))
}

async fn find_by_identity(
    pool: &PgPool,
    tenant_id: &str,
    operation_id: &str,
    idempotency_key: &str,
) -> RepoResult<Option<RuntimeOperationTask>> {
    let rows = sqlx::query(&format!(
        "SELECT {TASK_COLUMNS} FROM compute_runtime_operation_task WHERE tenant_id = $1 AND (operation_id = $2 OR idempotency_key = $3)"
    ))
    .bind(tenant_id)
    .bind(operation_id)
    .bind(idempotency_key)
    .fetch_all(pool)
    .await?;
    if rows.len() > 1 {
        return Err(invalid_task_data(
            "runtime task operation/idempotency uniqueness invariant violated",
        ));
    }
    rows.into_iter().next().map(row_to_task).transpose()
}

async fn select_by_identity(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    tenant_id: &str,
    operation_id: &str,
    idempotency_key: &str,
) -> RepoResult<Option<RuntimeOperationTask>> {
    let rows = sqlx::query(&format!(
        "SELECT {TASK_COLUMNS} FROM compute_runtime_operation_task WHERE tenant_id = $1 AND (operation_id = $2 OR idempotency_key = $3) FOR UPDATE"
    ))
    .bind(tenant_id)
    .bind(operation_id)
    .bind(idempotency_key)
    .fetch_all(&mut **transaction)
    .await?;
    if rows.len() > 1 {
        return Err(invalid_task_data(
            "runtime task operation/idempotency uniqueness invariant violated",
        ));
    }
    rows.into_iter().next().map(row_to_task).transpose()
}

pub async fn get(
    pool: &PgPool,
    tenant_id: &str,
    operation_id: &str,
) -> RepoResult<Option<RuntimeOperationTask>> {
    sqlx::query(&format!(
        "SELECT {TASK_COLUMNS} FROM compute_runtime_operation_task WHERE tenant_id = $1 AND operation_id = $2"
    ))
    .bind(tenant_id)
    .bind(operation_id)
    .fetch_optional(pool)
    .await?
    .map(row_to_task)
    .transpose()
}

pub async fn claim_next(
    pool: &PgPool,
    worker_id: &str,
) -> RepoResult<Option<RuntimeOperationTaskClaim>> {
    let mut transaction = pool.begin().await?;
    sqlx::query(
        "WITH expired AS (SELECT tenant_id, operation_id FROM compute_runtime_operation_task WHERE state = 'running' AND lease_expires_at <= clock_timestamp() ORDER BY lease_expires_at LIMIT 100 FOR UPDATE SKIP LOCKED) UPDATE compute_runtime_operation_task AS task SET state = 'outcome_unknown', failure_code = 'outcome_unknown', failure_operation = NULL, worker_id = NULL, lease_expires_at = NULL, lease_generation = task.lease_generation + 1, updated_at = clock_timestamp() FROM expired WHERE task.tenant_id = expired.tenant_id AND task.operation_id = expired.operation_id",
    )
    .execute(&mut *transaction)
    .await?;
    sqlx::query(
        "WITH expired AS (SELECT tenant_id, operation_id FROM compute_runtime_operation_task WHERE state = 'queued' AND deadline_at <= clock_timestamp() ORDER BY deadline_at LIMIT 100 FOR UPDATE SKIP LOCKED) UPDATE compute_runtime_operation_task AS task SET state = 'failed', failure_code = 'deadline_exceeded_before_execution', failure_operation = NULL, updated_at = clock_timestamp() FROM expired WHERE task.tenant_id = expired.tenant_id AND task.operation_id = expired.operation_id",
    )
    .execute(&mut *transaction)
    .await?;

    let row = sqlx::query(&format!(
        "WITH next_task AS (SELECT tenant_id, operation_id FROM compute_runtime_operation_task WHERE state = 'queued' AND deadline_at > clock_timestamp() ORDER BY created_at, tenant_id, operation_id LIMIT 1 FOR UPDATE SKIP LOCKED) UPDATE compute_runtime_operation_task AS task SET state = 'running', worker_id = $1, lease_expires_at = task.deadline_at, lease_generation = task.lease_generation + 1, attempts = task.attempts + 1, updated_at = clock_timestamp() FROM next_task WHERE task.tenant_id = next_task.tenant_id AND task.operation_id = next_task.operation_id RETURNING {TASK_RETURNING_COLUMNS}"
    ))
    .bind(worker_id)
    .fetch_optional(&mut *transaction)
    .await?;
    let Some(row) = row else {
        transaction.commit().await?;
        return Ok(None);
    };
    let task = row_to_task(row)?;
    let lease_expires_at_unix_ms = task
        .lease_expires_at_unix_ms
        .ok_or_else(|| invalid_task_data("claimed runtime operation is missing its lease"))?;
    let claim = RuntimeOperationTaskClaim {
        tenant_id: task.tenant_id,
        operation_id: task.operation_id,
        worker_id: worker_id.to_owned(),
        lease_generation: task.lease_generation,
        lease_expires_at_unix_ms,
        request: task.request,
    };
    transaction.commit().await?;
    Ok(Some(claim))
}

pub async fn complete(
    pool: &PgPool,
    claim: &RuntimeOperationTaskClaim,
    observation: &RuntimeOperationObservation,
) -> RepoResult<bool> {
    validate_runtime_operation_observation(&claim.request, observation)
        .map_err(|_| invalid_task_data("provider observation is inconsistent with its task"))?;
    let result_json = serde_json::to_value(observation)
        .map_err(|error| ComputeRepositoryError::SerializationFailure(error.to_string()))?;
    let mut transaction = pool.begin().await?;
    let updated = sqlx::query(
        "UPDATE compute_runtime_operation_task SET state = 'succeeded', observation_json = $1, failure_code = NULL, failure_operation = NULL, worker_id = NULL, lease_expires_at = NULL, updated_at = clock_timestamp() WHERE tenant_id = $2 AND operation_id = $3 AND state = 'running' AND worker_id = $4 AND lease_generation = $5 AND lease_expires_at > clock_timestamp()",
    )
    .bind(result_json)
    .bind(&claim.tenant_id)
    .bind(&claim.operation_id)
    .bind(&claim.worker_id)
    .bind(claim.lease_generation)
    .execute(&mut *transaction)
    .await?;
    if updated.rows_affected() != 1 {
        return Ok(false);
    }
    if let Some((instance_state, allocation_state, state_reason)) =
        successful_lifecycle_state(&claim.request, observation)
    {
        sqlx::query("UPDATE compute_instance SET state = $1, state_reason = $2, provider_instance_id = COALESCE($3, provider_instance_id), launched_at = CASE WHEN $1 = 'running' THEN COALESCE(launched_at, clock_timestamp()) ELSE launched_at END, stopped_at = CASE WHEN $1 = 'stopped' THEN clock_timestamp() WHEN $1 = 'running' THEN NULL ELSE stopped_at END, terminated_at = CASE WHEN $1 = 'terminated' THEN clock_timestamp() ELSE terminated_at END, last_failure = CASE WHEN $1 = 'failed' THEN last_failure ELSE NULL END, version = version + 1, updated_at = clock_timestamp() WHERE tenant_id = $4 AND compute_instance_id = $5 AND deleted_at IS NULL")
            .bind(instance_state)
            .bind(state_reason)
            .bind(observation.provider_instance_id.as_deref())
            .bind(&claim.tenant_id)
            .bind(&claim.request.instance_id)
            .execute(&mut *transaction)
            .await?;
        sqlx::query("UPDATE compute_allocation SET allocation_state = $1, fencing_generation = GREATEST(fencing_generation, $2), version = version + 1, updated_at = clock_timestamp() WHERE tenant_id = $3 AND compute_instance_id = $4 AND is_current = TRUE AND fencing_generation <= $2")
            .bind(allocation_state)
            .bind(claim.request.context.fencing_generation)
            .bind(&claim.tenant_id)
            .bind(&claim.request.instance_id)
            .execute(&mut *transaction)
            .await?;
    }
    transaction.commit().await?;
    Ok(true)
}

pub async fn fail(
    pool: &PgPool,
    claim: &RuntimeOperationTaskClaim,
    failure: RuntimeProviderError,
) -> RepoResult<bool> {
    let state = if failure == RuntimeProviderError::OutcomeUnknown {
        "outcome_unknown"
    } else {
        "failed"
    };
    let mut transaction = pool.begin().await?;
    let updated = sqlx::query(
        "UPDATE compute_runtime_operation_task SET state = $1, failure_code = $2, failure_operation = $3, worker_id = NULL, lease_expires_at = NULL, updated_at = clock_timestamp() WHERE tenant_id = $4 AND operation_id = $5 AND state = 'running' AND worker_id = $6 AND lease_generation = $7 AND lease_expires_at > clock_timestamp()",
    )
    .bind(state)
    .bind(failure_code(failure))
    .bind(failure_operation(failure))
    .bind(&claim.tenant_id)
    .bind(&claim.operation_id)
    .bind(&claim.worker_id)
    .bind(claim.lease_generation)
    .execute(&mut *transaction)
    .await?;
    if updated.rows_affected() != 1 {
        return Ok(false);
    }
    if failure != RuntimeProviderError::OutcomeUnknown {
        sqlx::query("UPDATE compute_instance SET state = 'failed', state_reason = 'provider_failure', last_failure = $1, version = version + 1, updated_at = clock_timestamp() WHERE tenant_id = $2 AND compute_instance_id = $3 AND deleted_at IS NULL")
            .bind(failure_code(failure))
            .bind(&claim.tenant_id)
            .bind(&claim.request.instance_id)
            .execute(&mut *transaction)
            .await?;
        sqlx::query("UPDATE compute_allocation SET allocation_state = 'failed', fencing_generation = GREATEST(fencing_generation, $1), version = version + 1, updated_at = clock_timestamp() WHERE tenant_id = $2 AND compute_instance_id = $3 AND is_current = TRUE AND fencing_generation <= $1")
            .bind(claim.request.context.fencing_generation)
            .bind(&claim.tenant_id)
            .bind(&claim.request.instance_id)
            .execute(&mut *transaction)
            .await?;
    }
    transaction.commit().await?;
    Ok(true)
}

fn successful_lifecycle_state(
    request: &RuntimeOperationRequest,
    observation: &RuntimeOperationObservation,
) -> Option<(&'static str, &'static str, &'static str)> {
    let applied = matches!(
        observation.outcome,
        RuntimeOperationOutcome::Applied | RuntimeOperationOutcome::AlreadyApplied
    );
    if !applied && !matches!(request.operation, RuntimeOperation::Inspect) {
        return None;
    }
    match (&request.operation, observation.state) {
        (
            RuntimeOperation::Create(_),
            RuntimeObservedState::Created | RuntimeObservedState::Running,
        ) => Some(("running", "active", "launch_completed")),
        (RuntimeOperation::Start, RuntimeObservedState::Running) => {
            Some(("running", "active", "started"))
        }
        (RuntimeOperation::Restart, RuntimeObservedState::Running) => {
            Some(("running", "active", "rebooted"))
        }
        (
            RuntimeOperation::Stop | RuntimeOperation::Inspect,
            RuntimeObservedState::Paused | RuntimeObservedState::Exited,
        ) => Some(("stopped", "active", "stopped")),
        (
            RuntimeOperation::Inspect,
            RuntimeObservedState::Created | RuntimeObservedState::Running,
        ) => Some(("running", "active", "observed_running")),
        (RuntimeOperation::Inspect, RuntimeObservedState::Restarting) => {
            Some(("running", "active", "observed_restarting"))
        }
        (RuntimeOperation::Inspect, RuntimeObservedState::Removing) => {
            Some(("shutting_down", "releasing", "observed_removing"))
        }
        (RuntimeOperation::Inspect, RuntimeObservedState::Dead) => {
            Some(("failed", "failed", "observed_dead"))
        }
        (
            RuntimeOperation::Delete,
            RuntimeObservedState::Removing
            | RuntimeObservedState::Exited
            | RuntimeObservedState::Dead,
        ) => Some(("terminated", "released", "terminated")),
        _ => None,
    }
}

pub(crate) fn row_to_task(row: sqlx::postgres::PgRow) -> RepoResult<RuntimeOperationTask> {
    let request: RuntimeOperationRequest = serde_json::from_value(
        row.try_get::<serde_json::Value, _>("request_json")?,
    )
    .map_err(|error| ComputeRepositoryError::InvalidRuntimeOperationData(error.to_string()))?;
    let state = match row.try_get::<String, _>("state")?.as_str() {
        "queued" => RuntimeOperationTaskState::Queued,
        "running" => RuntimeOperationTaskState::Running,
        "succeeded" => RuntimeOperationTaskState::Succeeded,
        "failed" => RuntimeOperationTaskState::Failed,
        "outcome_unknown" => RuntimeOperationTaskState::OutcomeUnknown,
        _ => return Err(invalid_task_data("invalid runtime operation task state")),
    };
    let observation = row
        .try_get::<Option<serde_json::Value>, _>("observation_json")?
        .map(serde_json::from_value)
        .transpose()
        .map_err(|error| ComputeRepositoryError::InvalidRuntimeOperationData(error.to_string()))?;
    let failure_operation = row.try_get::<Option<String>, _>("failure_operation")?;
    let failure = row
        .try_get::<Option<String>, _>("failure_code")?
        .map(|code| parse_failure_code(&code, failure_operation.as_deref()))
        .transpose()?;
    Ok(RuntimeOperationTask {
        tenant_id: row.try_get("tenant_id")?,
        task_id: row.try_get("task_id")?,
        operation_id: row.try_get("operation_id")?,
        request,
        state,
        observation,
        failure,
        lease_generation: row.try_get("lease_generation")?,
        attempts: row.try_get("attempts")?,
        worker_id: row.try_get("worker_id")?,
        lease_expires_at_unix_ms: row.try_get("lease_expires_at_unix_ms")?,
    })
}

fn failure_code(failure: RuntimeProviderError) -> &'static str {
    match failure {
        RuntimeProviderError::Unsupported { .. } => "unsupported",
        RuntimeProviderError::DeadlineExceededBeforeExecution => {
            "deadline_exceeded_before_execution"
        }
        RuntimeProviderError::Conflict => "conflict",
        RuntimeProviderError::NotFound => "not_found",
        RuntimeProviderError::Rejected => "rejected",
        RuntimeProviderError::Unavailable => "unavailable",
        RuntimeProviderError::OutcomeUnknown => "outcome_unknown",
        RuntimeProviderError::InvalidResponse => "invalid_response",
    }
}

fn failure_operation(failure: RuntimeProviderError) -> Option<&'static str> {
    match failure {
        RuntimeProviderError::Unsupported { operation } => Some(match operation {
            sdkwork_compute_service::RuntimeOperationKind::Create => "create",
            sdkwork_compute_service::RuntimeOperationKind::Start => "start",
            sdkwork_compute_service::RuntimeOperationKind::Stop => "stop",
            sdkwork_compute_service::RuntimeOperationKind::Restart => "restart",
            sdkwork_compute_service::RuntimeOperationKind::Delete => "delete",
            sdkwork_compute_service::RuntimeOperationKind::Inspect => "inspect",
        }),
        _ => None,
    }
}

fn parse_failure_code(code: &str, operation: Option<&str>) -> RepoResult<RuntimeProviderError> {
    match code {
        "unsupported" => Ok(RuntimeProviderError::Unsupported {
            operation: match operation {
                Some("create") => sdkwork_compute_service::RuntimeOperationKind::Create,
                Some("start") => sdkwork_compute_service::RuntimeOperationKind::Start,
                Some("stop") => sdkwork_compute_service::RuntimeOperationKind::Stop,
                Some("restart") => sdkwork_compute_service::RuntimeOperationKind::Restart,
                Some("delete") => sdkwork_compute_service::RuntimeOperationKind::Delete,
                Some("inspect") => sdkwork_compute_service::RuntimeOperationKind::Inspect,
                _ => return Err(invalid_task_data("invalid runtime operation failure kind")),
            },
        }),
        "deadline_exceeded_before_execution" => {
            Ok(RuntimeProviderError::DeadlineExceededBeforeExecution)
        }
        "conflict" => Ok(RuntimeProviderError::Conflict),
        "not_found" => Ok(RuntimeProviderError::NotFound),
        "rejected" => Ok(RuntimeProviderError::Rejected),
        "unavailable" => Ok(RuntimeProviderError::Unavailable),
        "outcome_unknown" => Ok(RuntimeProviderError::OutcomeUnknown),
        "invalid_response" => Ok(RuntimeProviderError::InvalidResponse),
        _ => Err(invalid_task_data("invalid runtime operation failure code")),
    }
}

fn invalid_task_data(message: &'static str) -> ComputeRepositoryError {
    ComputeRepositoryError::InvalidRuntimeOperationData(message.to_owned())
}
