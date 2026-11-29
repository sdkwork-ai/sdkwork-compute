//! PostgreSQL CRUD for `compute_instance`.

use sqlx::PgPool;

use crate::RepoResult;

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ComputeInstanceRow {
    pub tenant_id: String,
    pub instance_id: String,
    pub owned_by: String,
    pub purpose: String,
    pub offering_id: Option<String>,
    pub node_id: Option<String>,
    pub project_id: Option<String>,
    pub vcpu: i32,
    pub memory_mb: i64,
    pub disk_mb: i64,
    pub assurance_level: String,
    pub state: String,
    pub expires_at: Option<String>,
    pub renewed_until: Option<String>,
    pub endpoints: serde_json::Value,
    pub metrics: serde_json::Value,
    pub workspace_ref: Option<String>,
    pub last_failure: Option<String>,
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
    pub deleted_at: Option<String>,
}

const INSTANCE_COLUMNS: &str = "tenant_id, compute_instance_id AS instance_id, owned_by, purpose, compute_offering_id AS offering_id, compute_node_id AS node_id, project_id, vcpu, memory_mb, disk_mb, assurance_level, state, expires_at::text AS expires_at, renewed_until::text AS renewed_until, endpoints, metrics, workspace_ref, last_failure, version, created_at::text AS created_at, updated_at::text AS updated_at, deleted_at::text AS deleted_at";
const INSTANCE_KEY_FILTER: &str =
    "tenant_id = $1 AND compute_instance_id = $2 AND deleted_at IS NULL";
const INSERT_INSTANCE_SQL: &str = "INSERT INTO compute_instance (tenant_id, compute_instance_id, owned_by, purpose, compute_offering_id, vcpu, memory_mb, disk_mb, assurance_level, state, version, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'requested', 0, now(), now())";
const UPDATE_INSTANCE_STATE_SQL: &str = "UPDATE compute_instance SET state = $3, compute_node_id = COALESCE($4, compute_node_id), version = version + 1, updated_at = now() WHERE tenant_id = $1 AND compute_instance_id = $2 AND deleted_at IS NULL";
const UPSERT_INSTANCE_SQL: &str = "INSERT INTO compute_instance (tenant_id, compute_instance_id, owned_by, purpose, compute_offering_id, compute_node_id, project_id, vcpu, memory_mb, disk_mb, assurance_level, state, expires_at, renewed_until, endpoints, metrics, workspace_ref, last_failure, version, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13::timestamptz, $14::timestamptz, $15, $16, $17, $18, 0, now(), now()) ON CONFLICT (tenant_id, compute_instance_id) DO UPDATE SET owned_by = EXCLUDED.owned_by, purpose = EXCLUDED.purpose, compute_offering_id = EXCLUDED.compute_offering_id, compute_node_id = COALESCE(EXCLUDED.compute_node_id, compute_instance.compute_node_id), project_id = EXCLUDED.project_id, vcpu = EXCLUDED.vcpu, memory_mb = EXCLUDED.memory_mb, disk_mb = EXCLUDED.disk_mb, assurance_level = EXCLUDED.assurance_level, state = EXCLUDED.state, expires_at = EXCLUDED.expires_at, renewed_until = EXCLUDED.renewed_until, endpoints = EXCLUDED.endpoints, metrics = EXCLUDED.metrics, workspace_ref = EXCLUDED.workspace_ref, last_failure = EXCLUDED.last_failure, version = compute_instance.version + 1, updated_at = now()";
const EXPIRED_INSTANCE_FILTER: &str = "state = 'active' AND expires_at IS NOT NULL AND expires_at < $1::timestamptz AND deleted_at IS NULL ORDER BY expires_at ASC, compute_instance_id ASC LIMIT $2";

#[allow(clippy::too_many_arguments)]
pub async fn insert_instance(
    pool: &PgPool,
    tenant_id: &str,
    instance_id: &str,
    owned_by: &str,
    purpose: &str,
    offering_id: Option<&str>,
    vcpu: i32,
    memory_mb: i64,
    disk_mb: i64,
    assurance_level: &str,
) -> RepoResult<()> {
    sqlx::query(INSERT_INSTANCE_SQL)
        .bind(tenant_id)
        .bind(instance_id)
        .bind(owned_by)
        .bind(purpose)
        .bind(offering_id)
        .bind(vcpu)
        .bind(memory_mb)
        .bind(disk_mb)
        .bind(assurance_level)
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn get_instance(
    pool: &PgPool,
    tenant_id: &str,
    instance_id: &str,
) -> RepoResult<Option<ComputeInstanceRow>> {
    let query =
        format!("SELECT {INSTANCE_COLUMNS} FROM compute_instance WHERE {INSTANCE_KEY_FILTER}");
    let row = sqlx::query_as::<_, ComputeInstanceRow>(&query)
        .bind(tenant_id)
        .bind(instance_id)
        .fetch_optional(pool)
        .await?;
    Ok(row)
}

#[allow(clippy::too_many_arguments)]
pub async fn upsert_instance(
    pool: &PgPool,
    tenant_id: &str,
    instance_id: &str,
    owned_by: &str,
    purpose: &str,
    offering_id: Option<&str>,
    node_id: Option<&str>,
    project_id: Option<&str>,
    vcpu: i32,
    memory_mb: i64,
    disk_mb: i64,
    assurance_level: &str,
    state: &str,
    expires_at: Option<&str>,
    renewed_until: Option<&str>,
    endpoints: &serde_json::Value,
    metrics: &serde_json::Value,
    workspace_ref: Option<&str>,
    last_failure: Option<&str>,
) -> RepoResult<()> {
    sqlx::query(UPSERT_INSTANCE_SQL)
        .bind(tenant_id)
        .bind(instance_id)
        .bind(owned_by)
        .bind(purpose)
        .bind(offering_id)
        .bind(node_id)
        .bind(project_id)
        .bind(vcpu)
        .bind(memory_mb)
        .bind(disk_mb)
        .bind(assurance_level)
        .bind(state)
        .bind(expires_at)
        .bind(renewed_until)
        .bind(endpoints)
        .bind(metrics)
        .bind(workspace_ref)
        .bind(last_failure)
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn update_instance_state(
    pool: &PgPool,
    tenant_id: &str,
    instance_id: &str,
    state: &str,
    node_id: Option<&str>,
) -> RepoResult<()> {
    sqlx::query(UPDATE_INSTANCE_STATE_SQL)
        .bind(tenant_id)
        .bind(instance_id)
        .bind(state)
        .bind(node_id)
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn list_expired_instances(
    pool: &PgPool,
    now: &str,
    limit: i64,
) -> RepoResult<Vec<ComputeInstanceRow>> {
    let query =
        format!("SELECT {INSTANCE_COLUMNS} FROM compute_instance WHERE {EXPIRED_INSTANCE_FILTER}");
    let rows = sqlx::query_as::<_, ComputeInstanceRow>(&query)
        .bind(now)
        .bind(limit)
        .fetch_all(pool)
        .await?;
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::{
        EXPIRED_INSTANCE_FILTER, INSERT_INSTANCE_SQL, INSTANCE_COLUMNS, INSTANCE_KEY_FILTER,
        UPDATE_INSTANCE_STATE_SQL, UPSERT_INSTANCE_SQL,
    };

    #[test]
    fn instance_projection_aliases_physical_identifiers_to_domain_fields() {
        assert!(INSTANCE_COLUMNS.contains("compute_instance_id AS instance_id"));
        assert!(INSTANCE_COLUMNS.contains("compute_offering_id AS offering_id"));
        assert!(INSTANCE_COLUMNS.contains("compute_node_id AS node_id"));
    }

    #[test]
    fn instance_queries_use_baseline_physical_identifiers() {
        assert!(INSERT_INSTANCE_SQL.contains("compute_instance_id"));
        assert!(INSERT_INSTANCE_SQL.contains("compute_offering_id"));
        assert!(INSTANCE_KEY_FILTER.contains("compute_instance_id"));
        assert!(UPDATE_INSTANCE_STATE_SQL.contains("compute_instance_id"));
        assert!(UPDATE_INSTANCE_STATE_SQL.contains("compute_node_id"));
        assert!(UPSERT_INSTANCE_SQL.contains("ON CONFLICT (tenant_id, compute_instance_id)"));
        assert!(EXPIRED_INSTANCE_FILTER.contains("compute_instance_id"));
        assert!(!INSERT_INSTANCE_SQL.contains("(tenant_id, instance_id"));
        assert!(!UPDATE_INSTANCE_STATE_SQL.contains(" SET state = $3, node_id"));
    }
}
