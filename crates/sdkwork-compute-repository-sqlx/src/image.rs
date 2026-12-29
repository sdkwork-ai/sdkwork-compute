//! PostgreSQL CRUD for `compute_image`.

use sqlx::PgPool;

use crate::RepoResult;

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ComputeImageRow {
    pub tenant_id: String,
    pub image_id: String,
    pub display_name: Option<String>,
    pub image_reference: String,
    pub provider_type: String,
    pub architecture: String,
    pub os_type: String,
    pub description: Option<String>,
    pub status: String,
    pub metadata: serde_json::Value,
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
    pub deleted_at: Option<String>,
}

const IMAGE_COLUMNS: &str = "tenant_id, image_id, display_name, image_reference, provider_type, architecture, os_type, description, status, metadata, version, created_at::text AS created_at, updated_at::text AS updated_at, deleted_at::text AS deleted_at";

#[allow(clippy::too_many_arguments)]
pub async fn upsert(
    pool: &PgPool,
    tenant_id: &str,
    image_id: &str,
    display_name: Option<&str>,
    image_reference: &str,
    provider_type: &str,
    architecture: &str,
    os_type: &str,
    description: Option<&str>,
    status: &str,
    metadata: &serde_json::Value,
) -> RepoResult<()> {
    sqlx::query(
        "INSERT INTO compute_image (tenant_id, image_id, display_name, image_reference, provider_type, architecture, os_type, description, status, metadata, version, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 0, now(), now()) ON CONFLICT (tenant_id, image_id) DO UPDATE SET display_name = EXCLUDED.display_name, image_reference = EXCLUDED.image_reference, provider_type = EXCLUDED.provider_type, architecture = EXCLUDED.architecture, os_type = EXCLUDED.os_type, description = EXCLUDED.description, status = EXCLUDED.status, metadata = EXCLUDED.metadata, version = compute_image.version + 1, updated_at = now()",
    )
    .bind(tenant_id)
    .bind(image_id)
    .bind(display_name)
    .bind(image_reference)
    .bind(provider_type)
    .bind(architecture)
    .bind(os_type)
    .bind(description)
    .bind(status)
    .bind(metadata)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn get(
    pool: &PgPool,
    tenant_id: &str,
    image_id: &str,
) -> RepoResult<Option<ComputeImageRow>> {
    let query = format!(
        "SELECT {IMAGE_COLUMNS} FROM compute_image WHERE tenant_id = $1 AND image_id = $2 AND deleted_at IS NULL"
    );
    sqlx::query_as::<_, ComputeImageRow>(&query)
        .bind(tenant_id)
        .bind(image_id)
        .fetch_optional(pool)
        .await
        .map_err(Into::into)
}

#[allow(clippy::too_many_arguments)]
pub async fn list(
    pool: &PgPool,
    tenant_id: &str,
    status: Option<&str>,
    provider_type: Option<&str>,
    architecture: Option<&str>,
    limit: i64,
    offset: i64,
) -> RepoResult<(Vec<ComputeImageRow>, i64)> {
    let total: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::BIGINT FROM compute_image WHERE tenant_id = $1 AND deleted_at IS NULL AND ($2::text IS NULL OR status = $2) AND ($3::text IS NULL OR provider_type = $3) AND ($4::text IS NULL OR architecture = $4)",
    )
    .bind(tenant_id)
    .bind(status)
    .bind(provider_type)
    .bind(architecture)
    .fetch_one(pool)
    .await?;
    let query = format!(
        "SELECT {IMAGE_COLUMNS} FROM compute_image WHERE tenant_id = $1 AND deleted_at IS NULL AND ($2::text IS NULL OR status = $2) AND ($3::text IS NULL OR provider_type = $3) AND ($4::text IS NULL OR architecture = $4) ORDER BY image_id LIMIT $5 OFFSET $6"
    );
    let rows = sqlx::query_as::<_, ComputeImageRow>(&query)
        .bind(tenant_id)
        .bind(status)
        .bind(provider_type)
        .bind(architecture)
        .bind(limit)
        .bind(offset)
        .fetch_all(pool)
        .await?;
    Ok((rows, total))
}
