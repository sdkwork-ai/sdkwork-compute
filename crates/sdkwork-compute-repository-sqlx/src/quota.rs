//! PostgreSQL persistence and transactional enforcement for resource quotas.

use sdkwork_compute_service::{
    ComputeProvisionRequest, ComputeRepositoryError, ComputeResourceQuota,
};
use sqlx::{PgPool, Postgres, Row, Transaction};

fn tenant_lock_key(tenant_id: &str) -> String {
    format!(
        "compute-resource-quota:tenant:{}:{tenant_id}",
        tenant_id.len()
    )
}

fn project_lock_key(tenant_id: &str, project_id: &str) -> String {
    format!(
        "compute-resource-quota:project:{}:{tenant_id}:{}:{project_id}",
        tenant_id.len(),
        project_id.len()
    )
}

async fn lock_scope(
    transaction: &mut Transaction<'_, Postgres>,
    lock_key: String,
) -> Result<(), ComputeRepositoryError> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(lock_key)
        .execute(&mut **transaction)
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("lock_resource_quota", error))?;
    Ok(())
}

pub(crate) async fn lock_provision_scopes(
    transaction: &mut Transaction<'_, Postgres>,
    tenant_id: &str,
    project_id: Option<&str>,
) -> Result<(), ComputeRepositoryError> {
    lock_scope(transaction, tenant_lock_key(tenant_id)).await?;
    if let Some(project_id) = project_id {
        lock_scope(transaction, project_lock_key(tenant_id, project_id)).await?;
    }
    Ok(())
}

pub async fn upsert(
    pool: &PgPool,
    quota: &ComputeResourceQuota,
) -> Result<(), ComputeRepositoryError> {
    let mut transaction = pool
        .begin()
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("quota_begin", error))?;
    let (scope_type, scope_id, lock_key) = match quota.project_id.as_deref() {
        Some(project_id) => (
            "project",
            project_id,
            project_lock_key(&quota.tenant_id, project_id),
        ),
        None => (
            "tenant",
            quota.tenant_id.as_str(),
            tenant_lock_key(&quota.tenant_id),
        ),
    };
    lock_scope(&mut transaction, lock_key).await?;
    sqlx::query("INSERT INTO compute_resource_quota (tenant_id, scope_type, scope_id, max_instances, max_vcpu, max_memory_mb, max_disk_mb, max_gpu_count, version, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0, clock_timestamp(), clock_timestamp()) ON CONFLICT (tenant_id, scope_type, scope_id) DO UPDATE SET max_instances = EXCLUDED.max_instances, max_vcpu = EXCLUDED.max_vcpu, max_memory_mb = EXCLUDED.max_memory_mb, max_disk_mb = EXCLUDED.max_disk_mb, max_gpu_count = EXCLUDED.max_gpu_count, version = compute_resource_quota.version + 1, updated_at = clock_timestamp()")
        .bind(&quota.tenant_id)
        .bind(scope_type)
        .bind(scope_id)
        .bind(quota.max_instances)
        .bind(quota.max_vcpu)
        .bind(quota.max_memory_mb)
        .bind(quota.max_disk_mb)
        .bind(quota.max_gpu_count)
        .execute(&mut *transaction)
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("upsert_resource_quota", error))?;
    transaction
        .commit()
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("quota_commit", error))
}

pub(crate) async fn enforce_provision(
    transaction: &mut Transaction<'_, Postgres>,
    request: &ComputeProvisionRequest,
) -> Result<(), ComputeRepositoryError> {
    lock_provision_scopes(
        transaction,
        &request.tenant_id,
        request.project_id.as_deref(),
    )
    .await?;

    let rows = sqlx::query("SELECT scope_type, max_instances, max_vcpu, max_memory_mb, max_disk_mb, max_gpu_count FROM compute_resource_quota WHERE tenant_id = $1 AND ((scope_type = 'tenant' AND scope_id = $1) OR ($2::text IS NOT NULL AND scope_type = 'project' AND scope_id = $2)) ORDER BY scope_type FOR UPDATE")
        .bind(&request.tenant_id)
        .bind(request.project_id.as_deref())
        .fetch_all(&mut **transaction)
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("read_resource_quota", error))?;

    if rows.is_empty() {
        return Ok(());
    }

    let usage = sqlx::query("SELECT COUNT(*)::BIGINT AS tenant_instances, COALESCE(SUM(vcpu), 0)::BIGINT AS tenant_vcpu, COALESCE(SUM(memory_mb), 0)::BIGINT AS tenant_memory_mb, COALESCE(SUM(disk_mb), 0)::BIGINT AS tenant_disk_mb, COALESCE(SUM(gpu_count), 0)::BIGINT AS tenant_gpu_count, COUNT(*) FILTER (WHERE project_id = $2::text)::BIGINT AS project_instances, COALESCE(SUM(vcpu) FILTER (WHERE project_id = $2::text), 0)::BIGINT AS project_vcpu, COALESCE(SUM(memory_mb) FILTER (WHERE project_id = $2::text), 0)::BIGINT AS project_memory_mb, COALESCE(SUM(disk_mb) FILTER (WHERE project_id = $2::text), 0)::BIGINT AS project_disk_mb, COALESCE(SUM(gpu_count) FILTER (WHERE project_id = $2::text), 0)::BIGINT AS project_gpu_count FROM compute_instance WHERE tenant_id = $1 AND deleted_at IS NULL AND state IN ('pending', 'running', 'stopping', 'stopped')")
        .bind(&request.tenant_id)
        .bind(request.project_id.as_deref())
        .fetch_one(&mut **transaction)
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("measure_resource_quota", error))?;

    for row in rows {
        let scope_type: String = row.try_get("scope_type").map_err(|error| {
            ComputeRepositoryError::operation_failed("decode_resource_quota", error)
        })?;
        let prefix = if scope_type == "tenant" {
            "tenant"
        } else {
            "project"
        };
        let used_instances: i64 = usage
            .try_get(format!("{prefix}_instances").as_str())
            .map_err(|error| {
                ComputeRepositoryError::operation_failed("decode_resource_quota_usage", error)
            })?;
        let used_vcpu: i64 = usage
            .try_get(format!("{prefix}_vcpu").as_str())
            .map_err(|error| {
                ComputeRepositoryError::operation_failed("decode_resource_quota_usage", error)
            })?;
        let used_memory_mb: i64 = usage
            .try_get(format!("{prefix}_memory_mb").as_str())
            .map_err(|error| {
                ComputeRepositoryError::operation_failed("decode_resource_quota_usage", error)
            })?;
        let used_disk_mb: i64 = usage
            .try_get(format!("{prefix}_disk_mb").as_str())
            .map_err(|error| {
                ComputeRepositoryError::operation_failed("decode_resource_quota_usage", error)
            })?;
        let used_gpu_count: i64 = usage
            .try_get(format!("{prefix}_gpu_count").as_str())
            .map_err(|error| {
                ComputeRepositoryError::operation_failed("decode_resource_quota_usage", error)
            })?;
        let max_instances: i64 = row.try_get("max_instances").map_err(|error| {
            ComputeRepositoryError::operation_failed("decode_resource_quota", error)
        })?;
        let max_vcpu: i64 = row.try_get("max_vcpu").map_err(|error| {
            ComputeRepositoryError::operation_failed("decode_resource_quota", error)
        })?;
        let max_memory_mb: i64 = row.try_get("max_memory_mb").map_err(|error| {
            ComputeRepositoryError::operation_failed("decode_resource_quota", error)
        })?;
        let max_disk_mb: i64 = row.try_get("max_disk_mb").map_err(|error| {
            ComputeRepositoryError::operation_failed("decode_resource_quota", error)
        })?;
        let max_gpu_count: i64 = row.try_get("max_gpu_count").map_err(|error| {
            ComputeRepositoryError::operation_failed("decode_resource_quota", error)
        })?;

        if i128::from(used_instances) + 1 > i128::from(max_instances)
            || i128::from(used_vcpu) + i128::from(request.vcpu) > i128::from(max_vcpu)
            || i128::from(used_memory_mb) + i128::from(request.memory_mb)
                > i128::from(max_memory_mb)
            || i128::from(used_disk_mb) + i128::from(request.disk_mb) > i128::from(max_disk_mb)
            || i128::from(used_gpu_count) + i128::from(request.gpu_count)
                > i128::from(max_gpu_count)
        {
            return Err(ComputeRepositoryError::QuotaExceeded);
        }
    }
    Ok(())
}
