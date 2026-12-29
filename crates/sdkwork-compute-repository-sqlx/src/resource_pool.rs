//! PostgreSQL CRUD for `compute_resource_pool`.

use sqlx::PgPool;

use crate::RepoResult;

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ComputeResourcePoolRow {
    pub tenant_id: String,
    pub pool_id: String,
    pub display_name: Option<String>,
    pub pool_kind: String,
    pub provider_type: String,
    pub region: String,
    pub availability_zone: Option<String>,
    pub status: String,
    pub metadata: serde_json::Value,
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
    pub deleted_at: Option<String>,
}

const POOL_COLUMNS: &str = "tenant_id, pool_id, display_name, pool_kind, provider_type, region, availability_zone, status, metadata, version, created_at::text AS created_at, updated_at::text AS updated_at, deleted_at::text AS deleted_at";

#[allow(clippy::too_many_arguments)]
pub async fn upsert(
    pool: &PgPool,
    tenant_id: &str,
    pool_id: &str,
    display_name: Option<&str>,
    pool_kind: &str,
    provider_type: &str,
    region: &str,
    availability_zone: Option<&str>,
    status: &str,
    metadata: &serde_json::Value,
) -> RepoResult<()> {
    sqlx::query(
        "INSERT INTO compute_resource_pool (tenant_id, pool_id, display_name, pool_kind, provider_type, region, availability_zone, status, metadata, version, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 0, now(), now()) ON CONFLICT (tenant_id, pool_id) DO UPDATE SET display_name = EXCLUDED.display_name, pool_kind = EXCLUDED.pool_kind, provider_type = EXCLUDED.provider_type, region = EXCLUDED.region, availability_zone = EXCLUDED.availability_zone, status = EXCLUDED.status, metadata = EXCLUDED.metadata, version = compute_resource_pool.version + 1, updated_at = now()",
    )
    .bind(tenant_id)
    .bind(pool_id)
    .bind(display_name)
    .bind(pool_kind)
    .bind(provider_type)
    .bind(region)
    .bind(availability_zone)
    .bind(status)
    .bind(metadata)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn get(
    pool: &PgPool,
    tenant_id: &str,
    pool_id: &str,
) -> RepoResult<Option<ComputeResourcePoolRow>> {
    let query = format!(
        "SELECT {POOL_COLUMNS} FROM compute_resource_pool WHERE tenant_id = $1 AND pool_id = $2 AND deleted_at IS NULL"
    );
    sqlx::query_as::<_, ComputeResourcePoolRow>(&query)
        .bind(tenant_id)
        .bind(pool_id)
        .fetch_optional(pool)
        .await
        .map_err(Into::into)
}

pub async fn list(
    pool: &PgPool,
    tenant_id: &str,
    status: Option<&str>,
    provider_type: Option<&str>,
    limit: i64,
    offset: i64,
) -> RepoResult<(Vec<ComputeResourcePoolRow>, i64)> {
    let total: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::BIGINT FROM compute_resource_pool WHERE tenant_id = $1 AND deleted_at IS NULL AND ($2::text IS NULL OR status = $2) AND ($3::text IS NULL OR provider_type = $3)",
    )
    .bind(tenant_id)
    .bind(status)
    .bind(provider_type)
    .fetch_one(pool)
    .await?;
    let query = format!(
        "SELECT {POOL_COLUMNS} FROM compute_resource_pool WHERE tenant_id = $1 AND deleted_at IS NULL AND ($2::text IS NULL OR status = $2) AND ($3::text IS NULL OR provider_type = $3) ORDER BY pool_id LIMIT $4 OFFSET $5"
    );
    let rows = sqlx::query_as::<_, ComputeResourcePoolRow>(&query)
        .bind(tenant_id)
        .bind(status)
        .bind(provider_type)
        .bind(limit)
        .bind(offset)
        .fetch_all(pool)
        .await?;
    Ok((rows, total))
}
