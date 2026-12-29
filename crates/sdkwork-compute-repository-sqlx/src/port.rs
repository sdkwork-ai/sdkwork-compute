//! `ComputeRepository` port implementation over the sqlx free functions.
//!
//! Maps the row types to the domain model and delegates SQL to the sibling
//! modules, so the service crate stays storage-agnostic.

use async_trait::async_trait;
use sqlx::PgPool;
use std::sync::Arc;

use sdkwork_compute_service::cloud::{
    CatalogFilter, InstanceOperationReservation, ListInstancesFilter,
};
use sdkwork_compute_service::model::{
    ComputeAllocation, ComputeImage, ComputeInstance, ComputeNode, ComputeOffering,
    ComputeResourcePool, ComputeResourceQuota,
};
use sdkwork_compute_service::{
    ComputeProvisionRequest, ComputeProvisionedResources, ComputeRepository, ComputeRepositoryError,
    RuntimeOperationTask,
};
use sdkwork_database_id::IdGenerator;

use crate::allocation;
use crate::image;
use crate::instance;
use crate::node;
use crate::provisioning;
use crate::resource_pool;
use crate::runtime_operation;

/// PostgreSQL implementation of the compute repository port.
#[derive(Clone)]
pub struct PgComputeRepository {
    pool: Arc<PgPool>,
    id_generator: Option<Arc<dyn IdGenerator>>,
}

impl PgComputeRepository {
    pub fn new(pool: Arc<PgPool>) -> Self {
        Self {
            pool,
            id_generator: None,
        }
    }

    /// Constructs the repository with the approved SDKWORK ID provider for task rows.
    #[must_use]
    pub fn with_id_generator(pool: Arc<PgPool>, id_generator: Arc<dyn IdGenerator>) -> Self {
        Self {
            pool,
            id_generator: Some(id_generator),
        }
    }
}

fn capabilities_to_vec(value: &serde_json::Value) -> Result<Vec<String>, ComputeRepositoryError> {
    serde_json::from_value::<Vec<String>>(value.clone())
        .map_err(ComputeRepositoryError::invalid_stored_data)
}

fn row_to_node(row: node::ComputeNodeRow) -> Result<ComputeNode, ComputeRepositoryError> {
    let assurance_capabilities = capabilities_to_vec(&row.assurance_capabilities)?;
    Ok(ComputeNode {
        tenant_id: row.tenant_id,
        node_id: row.node_id,
        display_name: row.display_name,
        node_kind: row.node_kind,
        dispatch_endpoint: row.dispatch_endpoint,
        region: row.region,
        availability_zone: row.availability_zone,
        architecture: row.architecture,
        pool_id: row.pool_id,
        gpu_count: row.gpu_count,
        gpu_type: row.gpu_type,
        assurance_capabilities,
        capacity_vcpu: row.capacity_vcpu,
        capacity_memory_mb: row.capacity_memory_mb,
        capacity_disk_mb: row.capacity_disk_mb,
        max_units: row.max_units,
        status: row.status,
        last_heartbeat_at: row.last_heartbeat_at,
        health_state: row.health_state,
        metadata: row.metadata,
        version: row.version,
        created_at: row.created_at,
        updated_at: row.updated_at,
        deleted_at: row.deleted_at,
    })
}

pub(crate) fn row_to_instance(
    row: instance::ComputeInstanceRow,
) -> Result<ComputeInstance, ComputeRepositoryError> {
    let endpoints = serde_json::from_value::<Vec<serde_json::Value>>(row.endpoints.clone())
        .map_err(ComputeRepositoryError::invalid_stored_data)?;
    Ok(ComputeInstance {
        tenant_id: row.tenant_id,
        instance_id: row.instance_id,
        owned_by: row.owned_by,
        purpose: row.purpose,
        offering_id: row.offering_id,
        node_id: row.node_id,
        project_id: row.project_id,
        availability_zone: row.availability_zone,
        architecture: row.architecture,
        image_id: row.image_id,
        provider_instance_id: row.provider_instance_id,
        provider_type: row.provider_type,
        vcpu: row.vcpu,
        memory_mb: row.memory_mb,
        disk_mb: row.disk_mb,
        gpu_count: row.gpu_count,
        gpu_type: row.gpu_type,
        assurance_level: row.assurance_level,
        state: row.state,
        state_reason: row.state_reason,
        termination_protection: row.termination_protection,
        tags: row.tags,
        expires_at: row.expires_at,
        renewed_until: row.renewed_until,
        launched_at: row.launched_at,
        stopped_at: row.stopped_at,
        terminated_at: row.terminated_at,
        endpoints,
        metrics: row.metrics,
        workspace_ref: row.workspace_ref,
        last_failure: row.last_failure,
        version: row.version,
        created_at: row.created_at,
        updated_at: row.updated_at,
        deleted_at: row.deleted_at,
    })
}

fn row_to_offering(row: ComputeOfferingRow) -> ComputeOffering {
    ComputeOffering {
        tenant_id: row.tenant_id,
        offering_id: row.offering_id,
        display_name: row.display_name,
        vcpu: row.vcpu,
        memory_mb: row.memory_mb,
        disk_mb: row.disk_mb,
        assurance_level: row.assurance_level,
        unit_basis: row.unit_basis,
        family: row.family,
        architecture: row.architecture,
        virtualization_type: row.virtualization_type,
        provider_type: row.provider_type,
        node_kind: row.node_kind,
        gpu_count: row.gpu_count,
        gpu_type: row.gpu_type,
        network_performance: row.network_performance,
        elastic_scaling_supported: row.elastic_scaling_supported,
        serverless_supported: row.serverless_supported,
        status: row.status,
        version: row.version,
        created_at: row.created_at,
        updated_at: row.updated_at,
        deleted_at: row.deleted_at,
    }
}

fn row_to_image(row: image::ComputeImageRow) -> ComputeImage {
    ComputeImage {
        tenant_id: row.tenant_id,
        image_id: row.image_id,
        display_name: row.display_name,
        image_reference: row.image_reference,
        provider_type: row.provider_type,
        architecture: row.architecture,
        os_type: row.os_type,
        description: row.description,
        status: row.status,
        metadata: row.metadata,
        version: row.version,
        created_at: row.created_at,
        updated_at: row.updated_at,
        deleted_at: row.deleted_at,
    }
}

fn row_to_pool(row: resource_pool::ComputeResourcePoolRow) -> ComputeResourcePool {
    ComputeResourcePool {
        tenant_id: row.tenant_id,
        pool_id: row.pool_id,
        display_name: row.display_name,
        pool_kind: row.pool_kind,
        provider_type: row.provider_type,
        region: row.region,
        availability_zone: row.availability_zone,
        status: row.status,
        metadata: row.metadata,
        version: row.version,
        created_at: row.created_at,
        updated_at: row.updated_at,
        deleted_at: row.deleted_at,
    }
}

pub(crate) fn row_to_allocation(
    row: allocation::ComputeAllocationRow,
) -> Result<ComputeAllocation, ComputeRepositoryError> {
    let effective_target = row.effective_target.ok_or_else(|| {
        ComputeRepositoryError::invalid_stored_data(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "compute allocation is missing effective target",
        ))
    })?;
    Ok(ComputeAllocation {
        tenant_id: row.tenant_id,
        allocation_id: row.allocation_id,
        consumer_domain: row.consumer_domain,
        consumer_ref: row.consumer_ref,
        instance_id: row.instance_id,
        node_id: row.node_id,
        requested_target: row.requested_target,
        effective_target,
        allocation_state: row.allocation_state,
        lease_owner: row.lease_owner,
        lease_expires_at: row.lease_expires_at,
        fencing_generation: row.fencing_generation,
        is_current: row.is_current,
        version: row.version,
        created_at: row.created_at,
        updated_at: row.updated_at,
    })
}

#[async_trait]
impl ComputeRepository for PgComputeRepository {
    async fn provision(
        &self,
        request: ComputeProvisionRequest,
    ) -> Result<ComputeProvisionedResources, ComputeRepositoryError> {
        let id_generator = self
            .id_generator
            .as_deref()
            .ok_or(ComputeRepositoryError::InvalidRuntimeOperation)?;
        provisioning::provision(&self.pool, id_generator, request).await
    }

    async fn upsert_resource_quota(
        &self,
        quota: ComputeResourceQuota,
    ) -> Result<(), ComputeRepositoryError> {
        if !quota.validate() {
            return Err(ComputeRepositoryError::InvalidResourceQuota);
        }
        crate::quota::upsert(&self.pool, &quota).await
    }

    async fn upsert_node(&self, node: ComputeNode) -> Result<(), ComputeRepositoryError> {
        let assurance_capabilities = serde_json::Value::Array(
            node.assurance_capabilities
                .iter()
                .cloned()
                .map(serde_json::Value::String)
                .collect(),
        );
        node::upsert_node(
            &self.pool,
            &node.tenant_id,
            &node.node_id,
            node.display_name.as_deref(),
            &node.node_kind,
            &node.dispatch_endpoint,
            node.region.as_deref(),
            node.availability_zone.as_deref(),
            &node.architecture,
            node.pool_id.as_deref(),
            node.gpu_count,
            node.gpu_type.as_deref(),
            &assurance_capabilities,
            node.capacity_vcpu,
            node.capacity_memory_mb,
            node.capacity_disk_mb,
            node.max_units,
            &node.status,
            &node.metadata,
        )
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("upsert_node", error))?;
        Ok(())
    }

    async fn get_node(
        &self,
        tenant_id: &str,
        node_id: &str,
    ) -> Result<Option<ComputeNode>, ComputeRepositoryError> {
        node::get_node(&self.pool, tenant_id, node_id)
            .await
            .map_err(|error| ComputeRepositoryError::operation_failed("get_node", error))?
            .map(row_to_node)
            .transpose()
    }

    async fn list_eligible_nodes(
        &self,
        tenant_id: &str,
        node_kind: Option<&str>,
    ) -> Result<Vec<ComputeNode>, ComputeRepositoryError> {
        node::list_eligible_nodes(&self.pool, tenant_id, node_kind)
            .await
            .map_err(|error| {
                ComputeRepositoryError::operation_failed("list_eligible_nodes", error)
            })?
            .into_iter()
            .map(row_to_node)
            .collect::<Result<Vec<_>, _>>()
    }

    async fn upsert_offering(
        &self,
        offering: ComputeOffering,
    ) -> Result<(), ComputeRepositoryError> {
        sqlx::query(
            "INSERT INTO compute_offering (tenant_id, compute_offering_id, display_name, vcpu, memory_mb, disk_mb, assurance_level, unit_basis, family, architecture, virtualization_type, provider_type, node_kind, gpu_count, gpu_type, network_performance, elastic_scaling_supported, serverless_supported, status, version, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, 0, now(), now()) ON CONFLICT (tenant_id, compute_offering_id) DO UPDATE SET display_name = EXCLUDED.display_name, vcpu = EXCLUDED.vcpu, memory_mb = EXCLUDED.memory_mb, disk_mb = EXCLUDED.disk_mb, assurance_level = EXCLUDED.assurance_level, unit_basis = EXCLUDED.unit_basis, family = EXCLUDED.family, architecture = EXCLUDED.architecture, virtualization_type = EXCLUDED.virtualization_type, provider_type = EXCLUDED.provider_type, node_kind = EXCLUDED.node_kind, gpu_count = EXCLUDED.gpu_count, gpu_type = EXCLUDED.gpu_type, network_performance = EXCLUDED.network_performance, elastic_scaling_supported = EXCLUDED.elastic_scaling_supported, serverless_supported = EXCLUDED.serverless_supported, status = EXCLUDED.status, version = compute_offering.version + 1, updated_at = now()",
        )
        .bind(&offering.tenant_id)
        .bind(&offering.offering_id)
        .bind(offering.display_name.as_deref())
        .bind(offering.vcpu)
        .bind(offering.memory_mb)
        .bind(offering.disk_mb)
        .bind(&offering.assurance_level)
        .bind(&offering.unit_basis)
        .bind(&offering.family)
        .bind(&offering.architecture)
        .bind(&offering.virtualization_type)
        .bind(&offering.provider_type)
        .bind(&offering.node_kind)
        .bind(offering.gpu_count)
        .bind(offering.gpu_type.as_deref())
        .bind(offering.network_performance.as_deref())
        .bind(offering.elastic_scaling_supported)
        .bind(offering.serverless_supported)
        .bind(&offering.status)
        .execute(&*self.pool)
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("upsert_offering", error))?;
        Ok(())
    }

    async fn get_offering(
        &self,
        tenant_id: &str,
        offering_id: &str,
    ) -> Result<Option<ComputeOffering>, ComputeRepositoryError> {
        let row = sqlx::query_as::<_, ComputeOfferingRow>(
            "SELECT tenant_id, compute_offering_id AS offering_id, display_name, vcpu, memory_mb, disk_mb, assurance_level, unit_basis, family, architecture, virtualization_type, provider_type, node_kind, gpu_count, gpu_type, network_performance, elastic_scaling_supported, serverless_supported, status, version, created_at::text AS created_at, updated_at::text AS updated_at, deleted_at::text AS deleted_at FROM compute_offering WHERE tenant_id = $1 AND compute_offering_id = $2 AND deleted_at IS NULL",
        )
        .bind(tenant_id)
        .bind(offering_id)
        .fetch_optional(&*self.pool)
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("get_offering", error))?;
        Ok(row.map(row_to_offering))
    }

    async fn list_offerings(
        &self,
        tenant_id: &str,
        filter: &CatalogFilter,
    ) -> Result<(Vec<ComputeOffering>, i64), ComputeRepositoryError> {
        let total: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)::BIGINT FROM compute_offering WHERE tenant_id = $1 AND deleted_at IS NULL AND ($2::text IS NULL OR status = $2) AND ($3::text IS NULL OR provider_type = $3) AND ($4::text IS NULL OR architecture = $4) AND ($5::text IS NULL OR virtualization_type = $5)",
        )
        .bind(tenant_id)
        .bind(filter.status.as_deref())
        .bind(filter.provider_type.as_deref())
        .bind(filter.architecture.as_deref())
        .bind(filter.virtualization_type.as_deref())
        .fetch_one(&*self.pool)
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("count_offerings", error))?;
        let rows = sqlx::query_as::<_, ComputeOfferingRow>(
            "SELECT tenant_id, compute_offering_id AS offering_id, display_name, vcpu, memory_mb, disk_mb, assurance_level, unit_basis, family, architecture, virtualization_type, provider_type, node_kind, gpu_count, gpu_type, network_performance, elastic_scaling_supported, serverless_supported, status, version, created_at::text AS created_at, updated_at::text AS updated_at, deleted_at::text AS deleted_at FROM compute_offering WHERE tenant_id = $1 AND deleted_at IS NULL AND ($2::text IS NULL OR status = $2) AND ($3::text IS NULL OR provider_type = $3) AND ($4::text IS NULL OR architecture = $4) AND ($5::text IS NULL OR virtualization_type = $5) ORDER BY compute_offering_id LIMIT $6 OFFSET $7",
        )
        .bind(tenant_id)
        .bind(filter.status.as_deref())
        .bind(filter.provider_type.as_deref())
        .bind(filter.architecture.as_deref())
        .bind(filter.virtualization_type.as_deref())
        .bind(filter.limit)
        .bind(filter.offset)
        .fetch_all(&*self.pool)
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("list_offerings", error))?;
        Ok((rows.into_iter().map(row_to_offering).collect(), total))
    }

    async fn upsert_instance(
        &self,
        instance: ComputeInstance,
    ) -> Result<(), ComputeRepositoryError> {
        let endpoints = serde_json::Value::Array(instance.endpoints);
        instance::upsert_instance(
            &self.pool,
            &instance.tenant_id,
            &instance.instance_id,
            &instance.owned_by,
            &instance.purpose,
            instance.offering_id.as_deref(),
            instance.node_id.as_deref(),
            instance.project_id.as_deref(),
            instance.availability_zone.as_deref(),
            &instance.architecture,
            instance.image_id.as_deref(),
            instance.provider_instance_id.as_deref(),
            &instance.provider_type,
            instance.vcpu,
            instance.memory_mb,
            instance.disk_mb,
            instance.gpu_count,
            instance.gpu_type.as_deref(),
            &instance.assurance_level,
            &instance.state,
            instance.state_reason.as_deref(),
            instance.termination_protection,
            &instance.tags,
            instance.expires_at.as_deref(),
            instance.renewed_until.as_deref(),
            instance.launched_at.as_deref(),
            instance.stopped_at.as_deref(),
            instance.terminated_at.as_deref(),
            &endpoints,
            &instance.metrics,
            instance.workspace_ref.as_deref(),
            instance.last_failure.as_deref(),
        )
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("upsert_instance", error))?;
        Ok(())
    }

    async fn get_instance(
        &self,
        tenant_id: &str,
        instance_id: &str,
    ) -> Result<Option<ComputeInstance>, ComputeRepositoryError> {
        instance::get_instance(&self.pool, tenant_id, instance_id)
            .await
            .map_err(|error| ComputeRepositoryError::operation_failed("get_instance", error))?
            .map(row_to_instance)
            .transpose()
    }

    async fn upsert_allocation(
        &self,
        allocation: ComputeAllocation,
    ) -> Result<(), ComputeRepositoryError> {
        allocation::upsert_allocation(
            &self.pool,
            &allocation.tenant_id,
            &allocation.allocation_id,
            &allocation.consumer_domain,
            &allocation.consumer_ref,
            allocation.instance_id.as_deref(),
            allocation.node_id.as_deref(),
            allocation.requested_target.as_deref(),
            &allocation.effective_target,
            &allocation.allocation_state,
            allocation.lease_owner.as_deref(),
            allocation.lease_expires_at.as_deref(),
            allocation.fencing_generation,
            allocation.is_current,
        )
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("upsert_allocation", error))?;
        Ok(())
    }

    async fn get_allocation(
        &self,
        tenant_id: &str,
        allocation_id: &str,
    ) -> Result<Option<ComputeAllocation>, ComputeRepositoryError> {
        allocation::get_allocation(&self.pool, tenant_id, allocation_id)
            .await
            .map_err(|error| ComputeRepositoryError::operation_failed("get_allocation", error))?
            .map(row_to_allocation)
            .transpose()
    }

    async fn compare_and_set_allocation_state(
        &self,
        tenant_id: &str,
        allocation_id: &str,
        expected_version: i64,
        new_state: &str,
        _updated_at: &str,
    ) -> Result<bool, ComputeRepositoryError> {
        allocation::transition_allocation_state(
            &self.pool,
            tenant_id,
            allocation_id,
            new_state,
            expected_version,
        )
        .await
        .map_err(|error| {
            ComputeRepositoryError::operation_failed("compare_and_set_allocation_state", error)
        })
    }

    async fn list_expired_allocations(
        &self,
        tenant_id: &str,
        as_of: &str,
        limit: usize,
    ) -> Result<Vec<ComputeAllocation>, ComputeRepositoryError> {
        // Tenant filter rides in SQL for the PostgreSQL sweep.
        allocation::list_expired_allocations(&self.pool, tenant_id, as_of, limit as i64)
            .await
            .map_err(|error| {
                ComputeRepositoryError::operation_failed("list_expired_allocations", error)
            })?
            .into_iter()
            .map(row_to_allocation)
            .collect::<Result<Vec<_>, _>>()
    }

    async fn upsert_image(&self, image: ComputeImage) -> Result<(), ComputeRepositoryError> {
        crate::image::upsert(
            &self.pool,
            &image.tenant_id,
            &image.image_id,
            image.display_name.as_deref(),
            &image.image_reference,
            &image.provider_type,
            &image.architecture,
            &image.os_type,
            image.description.as_deref(),
            &image.status,
            &image.metadata,
        )
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("upsert_image", error))
    }

    async fn get_image(
        &self,
        tenant_id: &str,
        image_id: &str,
    ) -> Result<Option<ComputeImage>, ComputeRepositoryError> {
        crate::image::get(&self.pool, tenant_id, image_id)
            .await
            .map_err(|error| ComputeRepositoryError::operation_failed("get_image", error))
            .map(|row| row.map(row_to_image))
    }

    async fn list_images(
        &self,
        tenant_id: &str,
        filter: &CatalogFilter,
    ) -> Result<(Vec<ComputeImage>, i64), ComputeRepositoryError> {
        let (rows, total) = crate::image::list(
            &self.pool,
            tenant_id,
            filter.status.as_deref(),
            filter.provider_type.as_deref(),
            filter.architecture.as_deref(),
            filter.limit,
            filter.offset,
        )
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("list_images", error))?;
        Ok((rows.into_iter().map(row_to_image).collect(), total))
    }

    async fn upsert_resource_pool(
        &self,
        pool: ComputeResourcePool,
    ) -> Result<(), ComputeRepositoryError> {
        crate::resource_pool::upsert(
            &self.pool,
            &pool.tenant_id,
            &pool.pool_id,
            pool.display_name.as_deref(),
            &pool.pool_kind,
            &pool.provider_type,
            &pool.region,
            pool.availability_zone.as_deref(),
            &pool.status,
            &pool.metadata,
        )
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("upsert_resource_pool", error))
    }

    async fn get_resource_pool(
        &self,
        tenant_id: &str,
        pool_id: &str,
    ) -> Result<Option<ComputeResourcePool>, ComputeRepositoryError> {
        crate::resource_pool::get(&self.pool, tenant_id, pool_id)
            .await
            .map_err(|error| ComputeRepositoryError::operation_failed("get_resource_pool", error))
            .map(|row| row.map(row_to_pool))
    }

    async fn list_resource_pools(
        &self,
        tenant_id: &str,
        filter: &CatalogFilter,
    ) -> Result<(Vec<ComputeResourcePool>, i64), ComputeRepositoryError> {
        let (rows, total) = crate::resource_pool::list(
            &self.pool,
            tenant_id,
            filter.status.as_deref(),
            filter.provider_type.as_deref(),
            filter.limit,
            filter.offset,
        )
        .await
        .map_err(|error| {
            ComputeRepositoryError::operation_failed("list_resource_pools", error)
        })?;
        Ok((rows.into_iter().map(row_to_pool).collect(), total))
    }

    async fn list_instances(
        &self,
        tenant_id: &str,
        filter: &ListInstancesFilter,
    ) -> Result<(Vec<ComputeInstance>, i64), ComputeRepositoryError> {
        let (rows, total) = instance::list_instances(
            &self.pool,
            tenant_id,
            filter.owner.as_deref(),
            filter.state.as_deref(),
            filter.availability_zone.as_deref(),
            filter.instance_type_id.as_deref(),
            filter.limit,
            filter.offset,
        )
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("list_instances", error))?;
        let items = rows
            .into_iter()
            .map(row_to_instance)
            .collect::<Result<Vec<_>, _>>()?;
        Ok((items, total))
    }

    async fn enqueue_instance_operation(
        &self,
        reservation: InstanceOperationReservation,
    ) -> Result<(ComputeInstance, RuntimeOperationTask), ComputeRepositoryError> {
        let id_generator = self.id_generator.as_deref().ok_or_else(|| {
            ComputeRepositoryError::operation_failed(
                "enqueue_instance_operation",
                std::io::Error::other("approved ID provider is not configured"),
            )
        })?;
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(|error| ComputeRepositoryError::operation_failed("operation_begin", error))?;
        let request = reservation.request.clone();
        let existing = runtime_operation::find_by_identity_tx(
            &mut transaction,
            &reservation.tenant_id,
            &request.context.operation_id,
            &request.context.idempotency_key,
        )
        .await
        .map_err(map_runtime_operation_error)?;
        if let Some(existing) = existing {
            if existing.request != request {
                return Err(ComputeRepositoryError::IdempotencyConflict);
            }
            let instance_row = instance::lock_instance(
                &mut transaction,
                &reservation.tenant_id,
                &reservation.instance_id,
            )
            .await
            .map_err(|error| {
                ComputeRepositoryError::operation_failed("operation_instance_read", error)
            })?
            .ok_or(ComputeRepositoryError::NotFound)?;
            let instance = row_to_instance(instance_row)?;
            transaction
                .commit()
                .await
                .map_err(|error| ComputeRepositoryError::operation_failed("operation_commit", error))?;
            return Ok((instance, existing));
        }
        let instance_row = instance::lock_instance(
            &mut transaction,
            &reservation.tenant_id,
            &reservation.instance_id,
        )
        .await
        .map_err(|error| {
            ComputeRepositoryError::operation_failed("operation_instance_lock", error)
        })?
        .ok_or(ComputeRepositoryError::NotFound)?;
        if instance_row.deleted_at.is_some()
            || instance_row.version != reservation.expected_version
            || instance_row.state != reservation.expected_state
        {
            return Err(ComputeRepositoryError::InvalidInstanceState);
        }
        let task = runtime_operation::insert_new_tx(&mut transaction, id_generator, &request)
            .await
            .map_err(map_runtime_operation_error)?;
        instance::apply_lifecycle_state_in_tx(
            &mut transaction,
            &reservation.tenant_id,
            &reservation.instance_id,
            &reservation.next_state,
            &reservation.state_reason,
        )
        .await
        .map_err(|error| {
            ComputeRepositoryError::operation_failed("operation_instance_update", error)
        })?;
        let updated_row = instance::lock_instance(
            &mut transaction,
            &reservation.tenant_id,
            &reservation.instance_id,
        )
        .await
        .map_err(|error| {
            ComputeRepositoryError::operation_failed("operation_instance_read", error)
        })?
        .ok_or(ComputeRepositoryError::NotFound)?;
        let instance = row_to_instance(updated_row)?;
        transaction
            .commit()
            .await
            .map_err(|error| ComputeRepositoryError::operation_failed("operation_commit", error))?;
        Ok((instance, task))
    }

    async fn enqueue_runtime_operation(
        &self,
        request: sdkwork_compute_service::RuntimeOperationRequest,
    ) -> Result<sdkwork_compute_service::RuntimeOperationTask, ComputeRepositoryError> {
        let id_generator = self.id_generator.as_ref().ok_or_else(|| {
            ComputeRepositoryError::operation_failed(
                "enqueue_runtime_operation",
                std::io::Error::other("approved ID provider is not configured"),
            )
        })?;
        runtime_operation::enqueue(&self.pool, id_generator.as_ref(), &request)
            .await
            .map_err(map_runtime_operation_error)
    }

    async fn get_runtime_operation(
        &self,
        tenant_id: &str,
        operation_id: &str,
    ) -> Result<Option<sdkwork_compute_service::RuntimeOperationTask>, ComputeRepositoryError> {
        runtime_operation::get(&self.pool, tenant_id, operation_id)
            .await
            .map_err(|error| {
                ComputeRepositoryError::operation_failed("get_runtime_operation", error)
            })
    }

    async fn claim_next_runtime_operation(
        &self,
        worker_id: &str,
    ) -> Result<Option<sdkwork_compute_service::RuntimeOperationTaskClaim>, ComputeRepositoryError>
    {
        runtime_operation::claim_next(&self.pool, worker_id)
            .await
            .map_err(|error| {
                ComputeRepositoryError::operation_failed("claim_runtime_operation", error)
            })
    }

    async fn complete_runtime_operation(
        &self,
        claim: &sdkwork_compute_service::RuntimeOperationTaskClaim,
        observation: sdkwork_compute_service::RuntimeOperationObservation,
    ) -> Result<bool, ComputeRepositoryError> {
        runtime_operation::complete(&self.pool, claim, &observation)
            .await
            .map_err(|error| {
                ComputeRepositoryError::operation_failed("complete_runtime_operation", error)
            })
    }

    async fn fail_runtime_operation(
        &self,
        claim: &sdkwork_compute_service::RuntimeOperationTaskClaim,
        failure: sdkwork_compute_service::RuntimeProviderError,
    ) -> Result<bool, ComputeRepositoryError> {
        runtime_operation::fail(&self.pool, claim, failure)
            .await
            .map_err(|error| {
                ComputeRepositoryError::operation_failed("fail_runtime_operation", error)
            })
    }
}

fn map_runtime_operation_error(
    error: crate::ComputeRepositoryError,
) -> sdkwork_compute_service::ComputeRepositoryError {
    match error {
        crate::ComputeRepositoryError::InvalidRuntimeOperation => {
            sdkwork_compute_service::ComputeRepositoryError::InvalidRuntimeOperation
        }
        crate::ComputeRepositoryError::IdempotencyConflict => {
            sdkwork_compute_service::ComputeRepositoryError::IdempotencyConflict
        }
        crate::ComputeRepositoryError::InvalidRuntimeOperationData(_) => {
            sdkwork_compute_service::ComputeRepositoryError::invalid_stored_data(
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "runtime operation data is invalid",
                ),
            )
        }
        crate::ComputeRepositoryError::SerializationFailure(_) => {
            sdkwork_compute_service::ComputeRepositoryError::operation_failed(
                "serialize_runtime_operation_data",
                std::io::Error::other("runtime operation data could not be serialized"),
            )
        }
        crate::ComputeRepositoryError::IdProviderFailure(_) => {
            sdkwork_compute_service::ComputeRepositoryError::operation_failed(
                "generate_runtime_operation_id",
                std::io::Error::other("approved ID provider failed"),
            )
        }
        other => sdkwork_compute_service::ComputeRepositoryError::operation_failed(
            "enqueue_runtime_operation",
            other,
        ),
    }
}

#[cfg(test)]
mod runtime_operation_error_mapping_tests {
    use super::map_runtime_operation_error;
    use sdkwork_compute_service::ComputeRepositoryError as ServiceError;

    #[test]
    fn preserves_client_error_categories_and_keeps_internal_failures_internal() {
        assert!(matches!(
            map_runtime_operation_error(crate::ComputeRepositoryError::InvalidRuntimeOperation),
            ServiceError::InvalidRuntimeOperation
        ));
        assert!(matches!(
            map_runtime_operation_error(crate::ComputeRepositoryError::IdempotencyConflict),
            ServiceError::IdempotencyConflict
        ));
        assert!(matches!(
            map_runtime_operation_error(
                crate::ComputeRepositoryError::InvalidRuntimeOperationData("invalid".to_owned())
            ),
            ServiceError::InvalidStoredData(_)
        ));
        assert!(matches!(
            map_runtime_operation_error(crate::ComputeRepositoryError::IdProviderFailure(
                "private provider detail".to_owned()
            )),
            ServiceError::OperationFailed { .. }
        ));
        assert!(matches!(
            map_runtime_operation_error(crate::ComputeRepositoryError::SerializationFailure(
                "invalid payload detail".to_owned()
            )),
            ServiceError::OperationFailed { .. }
        ));
    }
}

#[derive(Debug, sqlx::FromRow)]
struct ComputeOfferingRow {
    tenant_id: String,
    offering_id: String,
    display_name: Option<String>,
    vcpu: i32,
    memory_mb: i64,
    disk_mb: i64,
    assurance_level: String,
    unit_basis: String,
    family: String,
    architecture: String,
    virtualization_type: String,
    provider_type: String,
    node_kind: String,
    gpu_count: i32,
    gpu_type: Option<String>,
    network_performance: Option<String>,
    elastic_scaling_supported: bool,
    serverless_supported: bool,
    status: String,
    version: i64,
    created_at: String,
    updated_at: String,
    deleted_at: Option<String>,
}
