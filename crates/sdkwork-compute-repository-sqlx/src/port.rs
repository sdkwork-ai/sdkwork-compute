//! `ComputeRepository` port implementation over the sqlx free functions.
//!
//! Maps the row types to the domain model and delegates SQL to the sibling
//! modules, so the service crate stays storage-agnostic.

use async_trait::async_trait;
use sqlx::PgPool;
use std::sync::Arc;

use sdkwork_compute_service::model::{
    ComputeAllocation, ComputeInstance, ComputeNode, ComputeOffering, ComputeResourceQuota,
};
use sdkwork_compute_service::{
    ComputeProvisionRequest, ComputeProvisionedResources, ComputeRepository, ComputeRepositoryError,
};
use sdkwork_database_id::IdGenerator;

use crate::allocation;
use crate::instance;
use crate::node;
use crate::provisioning;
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
        vcpu: row.vcpu,
        memory_mb: row.memory_mb,
        disk_mb: row.disk_mb,
        assurance_level: row.assurance_level,
        state: row.state,
        expires_at: row.expires_at,
        renewed_until: row.renewed_until,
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
            "INSERT INTO compute_offering (tenant_id, compute_offering_id, display_name, vcpu, memory_mb, disk_mb, assurance_level, unit_basis, status, version, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 0, now(), now()) ON CONFLICT (tenant_id, compute_offering_id) DO UPDATE SET display_name = EXCLUDED.display_name, vcpu = EXCLUDED.vcpu, memory_mb = EXCLUDED.memory_mb, disk_mb = EXCLUDED.disk_mb, assurance_level = EXCLUDED.assurance_level, unit_basis = EXCLUDED.unit_basis, status = EXCLUDED.status, version = compute_offering.version + 1, updated_at = now()",
        )
        .bind(&offering.tenant_id)
        .bind(&offering.offering_id)
        .bind(offering.display_name.as_deref())
        .bind(offering.vcpu)
        .bind(offering.memory_mb)
        .bind(offering.disk_mb)
        .bind(&offering.assurance_level)
        .bind(&offering.unit_basis)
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
            "SELECT tenant_id, compute_offering_id AS offering_id, display_name, vcpu, memory_mb, disk_mb, assurance_level, unit_basis, status, version, created_at::text AS created_at, updated_at::text AS updated_at, deleted_at::text AS deleted_at FROM compute_offering WHERE tenant_id = $1 AND compute_offering_id = $2 AND deleted_at IS NULL",
        )
        .bind(tenant_id)
        .bind(offering_id)
        .fetch_optional(&*self.pool)
        .await
        .map_err(|error| ComputeRepositoryError::operation_failed("get_offering", error))?;
        Ok(row.map(|row| ComputeOffering {
            tenant_id: row.tenant_id,
            offering_id: row.offering_id,
            display_name: row.display_name,
            vcpu: row.vcpu,
            memory_mb: row.memory_mb,
            disk_mb: row.disk_mb,
            assurance_level: row.assurance_level,
            unit_basis: row.unit_basis,
            status: row.status,
            version: row.version,
            created_at: row.created_at,
            updated_at: row.updated_at,
            deleted_at: row.deleted_at,
        }))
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
            instance.vcpu,
            instance.memory_mb,
            instance.disk_mb,
            &instance.assurance_level,
            &instance.state,
            instance.expires_at.as_deref(),
            instance.renewed_until.as_deref(),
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
    status: String,
    version: i64,
    created_at: String,
    updated_at: String,
    deleted_at: Option<String>,
}
