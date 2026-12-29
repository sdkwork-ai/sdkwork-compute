//! Atomic PostgreSQL Compute provisioning.

use sdkwork_compute_service::{
    ComputeProvisionRequest, ComputeProvisionedResources, ComputeRepositoryError,
};
use sdkwork_database_id::IdGenerator;
use sqlx::{PgPool, Row};

use crate::{allocation, instance, node, port, quota, runtime_operation};

pub async fn provision(
    pool: &PgPool,
    id_generator: &dyn IdGenerator,
    request: ComputeProvisionRequest,
) -> Result<ComputeProvisionedResources, ComputeRepositoryError> {
    request
        .validate()
        .map_err(|_| ComputeRepositoryError::InvalidRuntimeOperation)?;
    let mut transaction = pool
        .begin()
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("provision_begin", error))?;

    if let Some(existing) = sqlx::query(
        "SELECT operation_id, request_json FROM compute_runtime_operation_task WHERE tenant_id = $1 AND (operation_id = $2 OR idempotency_key = $3) FOR UPDATE",
    )
    .bind(&request.tenant_id)
    .bind(&request.operation_id)
    .bind(&request.idempotency_key)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| ComputeRepositoryError::operation_failed("provision_identity", error))?
    {
        let operation_id: String = existing
            .try_get("operation_id")
            .map_err(|error| ComputeRepositoryError::operation_failed("provision_identity", error))?;
        let existing_request: sdkwork_compute_service::RuntimeOperationRequest = serde_json::from_value(
            existing
                .try_get::<serde_json::Value, _>("request_json")
                .map_err(|error| ComputeRepositoryError::operation_failed("provision_identity", error))?,
        )
        .map_err(|error| ComputeRepositoryError::operation_failed("provision_identity", error))?;
        let expected = request
            .runtime_request(&existing_request.node_id)
            .map_err(|_| ComputeRepositoryError::InvalidRuntimeOperation)?;
        if existing_request != expected || operation_id != request.operation_id {
            return Err(ComputeRepositoryError::IdempotencyConflict);
        }
        transaction
            .commit()
            .await
            .map_err(|error| ComputeRepositoryError::operation_failed("provision_commit", error))?;
        return load_existing(pool, &request).await;
    }

    quota::enforce_provision(&mut transaction, &request).await?;
    let node_rows = select_nodes(&mut transaction, &request).await?;
    let mut selected_node = None;
    for candidate in node_rows {
        let occupied = sqlx::query(
        "SELECT count(*)::BIGINT AS units, COALESCE(sum(vcpu), 0)::BIGINT AS vcpu, COALESCE(sum(memory_mb), 0)::BIGINT AS memory_mb, COALESCE(sum(disk_mb), 0)::BIGINT AS disk_mb, COALESCE(sum(gpu_count), 0)::BIGINT AS gpu_count FROM compute_instance WHERE compute_node_id = $1 AND deleted_at IS NULL AND state IN ('pending', 'running', 'stopping', 'stopped') AND tenant_id = $2",
        )
        .bind(&candidate.node_id)
        .bind(&candidate.tenant_id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("provision_capacity", error))?;
        let units: i64 = occupied.try_get("units").map_err(|error| {
            ComputeRepositoryError::operation_failed("provision_capacity", error)
        })?;
        let used_vcpu: i64 = occupied.try_get("vcpu").map_err(|error| {
            ComputeRepositoryError::operation_failed("provision_capacity", error)
        })?;
        let used_memory: i64 = occupied.try_get("memory_mb").map_err(|error| {
            ComputeRepositoryError::operation_failed("provision_capacity", error)
        })?;
        let used_disk: i64 = occupied.try_get("disk_mb").map_err(|error| {
            ComputeRepositoryError::operation_failed("provision_capacity", error)
        })?;
        let used_gpu: i64 = occupied.try_get("gpu_count").map_err(|error| {
            ComputeRepositoryError::operation_failed("provision_capacity", error)
        })?;
        if units < i64::from(candidate.max_units)
            && used_vcpu + i64::from(request.vcpu) <= i64::from(candidate.capacity_vcpu)
            && used_memory + request.memory_mb <= candidate.capacity_memory_mb
            && used_disk + request.disk_mb <= candidate.capacity_disk_mb
            && used_gpu + i64::from(request.gpu_count) <= i64::from(candidate.gpu_count)
        {
            selected_node = Some(candidate);
            break;
        }
    }
    let node_row = selected_node.ok_or(ComputeRepositoryError::NoCapacity)?;
    let instance_exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM compute_instance WHERE tenant_id = $1 AND compute_instance_id = $2)",
    )
    .bind(&request.tenant_id)
    .bind(&request.instance_id)
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| ComputeRepositoryError::operation_failed("provision_identity", error))?;
    let allocation_exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM compute_allocation WHERE tenant_id = $1 AND (compute_allocation_id = $2 OR (is_current = TRUE AND consumer_domain = $3 AND consumer_ref = $4)))",
    )
    .bind(&request.tenant_id)
    .bind(&request.allocation_id)
    .bind(&request.consumer_domain)
    .bind(&request.consumer_ref)
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| ComputeRepositoryError::operation_failed("provision_identity", error))?;
    if instance_exists || allocation_exists {
        return Err(ComputeRepositoryError::ProvisioningConflict);
    }

    let runtime_request = request
        .runtime_request(&node_row.node_id)
        .map_err(|_| ComputeRepositoryError::InvalidRuntimeOperation)?;
    let effective_target = request
        .requested_target
        .clone()
        .unwrap_or_else(|| "in_process".to_owned());
    if !matches!(effective_target.as_str(), "in_process" | "cloud" | "host") {
        return Err(ComputeRepositoryError::InvalidRuntimeOperation);
    }
    let instance_sql = "INSERT INTO compute_instance (tenant_id, compute_instance_id, owned_by, purpose, compute_offering_id, compute_node_id, project_id, availability_zone, architecture, image_id, provider_instance_id, provider_type, vcpu, memory_mb, disk_mb, gpu_count, gpu_type, assurance_level, state, state_reason, termination_protection, tags, launched_at, stopped_at, terminated_at, version, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NULL, $11, $12, $13, $14, $15, $16, $17, 'pending', 'launch_requested', FALSE, $18, NULL, NULL, NULL, 0, now(), now())";
    sqlx::query(instance_sql)
        .bind(&request.tenant_id)
        .bind(&request.instance_id)
        .bind(&request.subject_id)
        .bind(&request.purpose)
        .bind(request.offering_id.as_deref())
        .bind(&node_row.node_id)
        .bind(request.project_id.as_deref())
        .bind(
            request
                .availability_zone
                .as_deref()
                .or(node_row.availability_zone.as_deref()),
        )
        .bind(&request.architecture)
        .bind(request.image_id.as_deref())
        .bind(&request.provider_type)
        .bind(request.vcpu)
        .bind(request.memory_mb)
        .bind(request.disk_mb)
        .bind(request.gpu_count)
        .bind(request.gpu_type.as_deref())
        .bind(&request.assurance_level)
        .bind(&request.tags)
        .execute(&mut *transaction)
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("provision_instance", error))?;
    let allocation_sql = "INSERT INTO compute_allocation (tenant_id, compute_allocation_id, consumer_domain, consumer_ref, compute_instance_id, compute_node_id, requested_target, effective_target, allocation_state, lease_owner, lease_expires_at, fencing_generation, is_current, version, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'allocating', $9, $10::timestamptz, 0, TRUE, 0, now(), now())";

    sqlx::query(allocation_sql)
        .bind(&request.tenant_id)
        .bind(&request.allocation_id)
        .bind(&request.consumer_domain)
        .bind(&request.consumer_ref)
        .bind(&request.instance_id)
        .bind(&node_row.node_id)
        .bind(request.requested_target.as_deref())
        .bind(&effective_target)
        .bind(&request.subject_id)
        .bind(request.lease_expires_at.as_deref())
        .execute(&mut *transaction)
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("provision_allocation", error))?;

    let task_id = id_generator
        .next_id()
        .map_err(|error| {
            ComputeRepositoryError::operation_failed(
                "provision_task_id",
                std::io::Error::other(error.to_string()),
            )
        })?
        .parse::<i64>()
        .map_err(|error| ComputeRepositoryError::operation_failed("provision_task_id", error))?;
    let request_json = serde_json::to_value(&runtime_request).map_err(|error| {
        ComputeRepositoryError::operation_failed("provision_task_serialize", error)
    })?;
    sqlx::query("INSERT INTO compute_runtime_operation_task (id, tenant_id, operation_id, idempotency_key, task_id, instance_id, node_id, request_json, state, lease_generation, attempts, deadline_at, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'queued', 0, 0, to_timestamp($9::DOUBLE PRECISION / 1000), clock_timestamp(), clock_timestamp())")
        .bind(task_id)
        .bind(&request.tenant_id)
        .bind(&request.operation_id)
        .bind(&request.idempotency_key)
        .bind(&request.task_id)
        .bind(&request.instance_id)
        .bind(&node_row.node_id)
        .bind(request_json)
        .bind(request.deadline_unix_ms)
        .execute(&mut *transaction)
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("provision_task", error))?;
    transaction
        .commit()
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("provision_commit", error))?;
    load_existing(pool, &request).await
}

async fn select_nodes(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    request: &ComputeProvisionRequest,
) -> Result<Vec<node::ComputeNodeRow>, ComputeRepositoryError> {
    let rows = sqlx::query_as::<_, node::ComputeNodeRow>("SELECT tenant_id, compute_node_id AS node_id, display_name, node_kind, dispatch_endpoint, region, availability_zone, architecture, pool_id, gpu_count, gpu_type, assurance_capabilities, capacity_vcpu, capacity_memory_mb, capacity_disk_mb, max_units, status, last_heartbeat_at::text AS last_heartbeat_at, health_state, metadata, version, created_at::text AS created_at, updated_at::text AS updated_at, deleted_at::text AS deleted_at FROM compute_node WHERE tenant_id = $1 AND status = 'active' AND deleted_at IS NULL AND ($2::text IS NULL OR compute_node_id = $2) AND ($3::text IS NULL OR node_kind = $3) AND ($4::text IS NULL OR region = $4) AND ($5::text IS NULL OR availability_zone = $5) AND architecture = $6 AND gpu_count >= $7 AND ($8::text IS NULL OR gpu_type = $8) ORDER BY max_units DESC, compute_node_id FOR UPDATE")
        .bind(&request.tenant_id)
        .bind(request.node_id.as_deref())
        .bind(request.node_kind.as_deref().or(Some(request.provider_type.as_str())))
        .bind(request.region.as_deref())
        .bind(request.availability_zone.as_deref())
        .bind(&request.architecture)
        .bind(request.gpu_count)
        .bind(request.gpu_type.as_deref())
        .fetch_all(&mut **transaction)
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("provision_nodes", error))?;
    Ok(rows
        .into_iter()
        .filter(|row| {
            let assurance =
                serde_json::from_value::<Vec<String>>(row.assurance_capabilities.clone())
                    .unwrap_or_default();
            assurance.is_empty() || assurance.contains(&request.assurance_level)
        })
        .collect())
}

async fn load_existing(
    pool: &PgPool,
    request: &ComputeProvisionRequest,
) -> Result<ComputeProvisionedResources, ComputeRepositoryError> {
    let task = runtime_operation::get(pool, &request.tenant_id, &request.operation_id)
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("provision_task_read", error))?
        .ok_or(ComputeRepositoryError::ProvisioningConflict)?;
    let instance_row = sqlx::query_as::<_, instance::ComputeInstanceRow>("SELECT tenant_id, compute_instance_id AS instance_id, owned_by, purpose, compute_offering_id AS offering_id, compute_node_id AS node_id, project_id, availability_zone, architecture, image_id, provider_instance_id, provider_type, vcpu, memory_mb, disk_mb, gpu_count, gpu_type, assurance_level, state, state_reason, termination_protection, tags, expires_at::text AS expires_at, renewed_until::text AS renewed_until, launched_at::text AS launched_at, stopped_at::text AS stopped_at, terminated_at::text AS terminated_at, endpoints, metrics, workspace_ref, last_failure, version, created_at::text AS created_at, updated_at::text AS updated_at, deleted_at::text AS deleted_at FROM compute_instance WHERE tenant_id = $1 AND compute_instance_id = $2")
        .bind(&request.tenant_id).bind(&request.instance_id).fetch_optional(pool).await
        .map_err(|error| ComputeRepositoryError::operation_failed("provision_instance_read", error))?
        .ok_or(ComputeRepositoryError::ProvisioningConflict)?;
    let allocation_row = sqlx::query_as::<_, allocation::ComputeAllocationRow>("SELECT tenant_id, compute_allocation_id AS allocation_id, consumer_domain, consumer_ref, compute_instance_id AS instance_id, compute_node_id AS node_id, requested_target, effective_target, allocation_state, lease_owner, lease_expires_at::text AS lease_expires_at, fencing_generation, is_current, version, created_at::text AS created_at, updated_at::text AS updated_at FROM compute_allocation WHERE tenant_id = $1 AND compute_allocation_id = $2")
        .bind(&request.tenant_id).bind(&request.allocation_id).fetch_optional(pool).await
        .map_err(|error| ComputeRepositoryError::operation_failed("provision_allocation_read", error))?
        .ok_or(ComputeRepositoryError::ProvisioningConflict)?;
    Ok(ComputeProvisionedResources {
        instance: port::row_to_instance(instance_row)?,
        allocation: port::row_to_allocation(allocation_row)?,
        runtime_task: task,
    })
}
