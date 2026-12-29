//! Compute repository port + in-memory implementation.
//!
//! The [`ComputeRepository`] trait is the storage port the service depends
//! on (sandbox-module pattern: `Arc<dyn Trait>` with `#[async_trait]`).
//! [`InMemoryComputeRepository`] is the test/lightweight implementation; the
//! sqlx crate provides the PostgreSQL implementation.

use std::collections::HashMap;
use std::sync::{Mutex, RwLock};

use async_trait::async_trait;

use crate::cloud::{
    CatalogFilter, InstanceOperationReservation, ListInstancesFilter,
};
use crate::error::ComputeRepositoryError;
use crate::lifecycle_task::{
    RuntimeOperationTask, RuntimeOperationTaskClaim, RuntimeOperationTaskState,
};
use crate::model::{
    ComputeAllocation, ComputeImage, ComputeInstance, ComputeNode, ComputeOffering,
    ComputeResourcePool, ComputeResourceQuota,
};
use crate::provisioning::{ComputeProvisionRequest, ComputeProvisionedResources};
use crate::runtime_provider::{
    validate_runtime_operation_observation, RuntimeObservedState, RuntimeOperation,
    RuntimeOperationObservation, RuntimeOperationOutcome, RuntimeOperationRequest,
    RuntimeProviderError,
};

/// Storage port for the compute domain. All operations are tenant-scoped by
/// the `tenant_id` leading argument.
#[async_trait]
pub trait ComputeRepository: Send + Sync {
    async fn provision(
        &self,
        request: ComputeProvisionRequest,
    ) -> Result<ComputeProvisionedResources, ComputeRepositoryError>;
    async fn upsert_resource_quota(
        &self,
        quota: ComputeResourceQuota,
    ) -> Result<(), ComputeRepositoryError>;
    async fn upsert_node(&self, node: ComputeNode) -> Result<(), ComputeRepositoryError>;
    async fn get_node(
        &self,
        tenant_id: &str,
        node_id: &str,
    ) -> Result<Option<ComputeNode>, ComputeRepositoryError>;
    async fn list_eligible_nodes(
        &self,
        tenant_id: &str,
        node_kind: Option<&str>,
    ) -> Result<Vec<ComputeNode>, ComputeRepositoryError>;

    async fn upsert_offering(
        &self,
        offering: ComputeOffering,
    ) -> Result<(), ComputeRepositoryError>;
    async fn get_offering(
        &self,
        tenant_id: &str,
        offering_id: &str,
    ) -> Result<Option<ComputeOffering>, ComputeRepositoryError>;

    async fn upsert_instance(
        &self,
        instance: ComputeInstance,
    ) -> Result<(), ComputeRepositoryError>;
    async fn get_instance(
        &self,
        tenant_id: &str,
        instance_id: &str,
    ) -> Result<Option<ComputeInstance>, ComputeRepositoryError>;

    async fn upsert_allocation(
        &self,
        allocation: ComputeAllocation,
    ) -> Result<(), ComputeRepositoryError>;
    async fn get_allocation(
        &self,
        tenant_id: &str,
        allocation_id: &str,
    ) -> Result<Option<ComputeAllocation>, ComputeRepositoryError>;
    async fn compare_and_set_allocation_state(
        &self,
        tenant_id: &str,
        allocation_id: &str,
        expected_version: i64,
        new_state: &str,
        updated_at: &str,
    ) -> Result<bool, ComputeRepositoryError>;
    async fn list_expired_allocations(
        &self,
        tenant_id: &str,
        as_of: &str,
        limit: usize,
    ) -> Result<Vec<ComputeAllocation>, ComputeRepositoryError>;

    async fn upsert_image(&self, image: ComputeImage) -> Result<(), ComputeRepositoryError>;
    async fn get_image(
        &self,
        tenant_id: &str,
        image_id: &str,
    ) -> Result<Option<ComputeImage>, ComputeRepositoryError>;
    async fn list_images(
        &self,
        tenant_id: &str,
        filter: &CatalogFilter,
    ) -> Result<(Vec<ComputeImage>, i64), ComputeRepositoryError>;

    async fn upsert_resource_pool(
        &self,
        pool: ComputeResourcePool,
    ) -> Result<(), ComputeRepositoryError>;
    async fn get_resource_pool(
        &self,
        tenant_id: &str,
        pool_id: &str,
    ) -> Result<Option<ComputeResourcePool>, ComputeRepositoryError>;
    async fn list_resource_pools(
        &self,
        tenant_id: &str,
        filter: &CatalogFilter,
    ) -> Result<(Vec<ComputeResourcePool>, i64), ComputeRepositoryError>;

    async fn list_offerings(
        &self,
        tenant_id: &str,
        filter: &CatalogFilter,
    ) -> Result<(Vec<ComputeOffering>, i64), ComputeRepositoryError>;

    async fn list_instances(
        &self,
        tenant_id: &str,
        filter: &ListInstancesFilter,
    ) -> Result<(Vec<ComputeInstance>, i64), ComputeRepositoryError>;

    async fn enqueue_instance_operation(
        &self,
        reservation: InstanceOperationReservation,
    ) -> Result<(ComputeInstance, RuntimeOperationTask), ComputeRepositoryError>;

    async fn enqueue_runtime_operation(
        &self,
        request: RuntimeOperationRequest,
    ) -> Result<RuntimeOperationTask, ComputeRepositoryError>;
    async fn get_runtime_operation(
        &self,
        tenant_id: &str,
        operation_id: &str,
    ) -> Result<Option<RuntimeOperationTask>, ComputeRepositoryError>;
    async fn claim_next_runtime_operation(
        &self,
        worker_id: &str,
    ) -> Result<Option<RuntimeOperationTaskClaim>, ComputeRepositoryError>;
    async fn complete_runtime_operation(
        &self,
        claim: &RuntimeOperationTaskClaim,
        observation: RuntimeOperationObservation,
    ) -> Result<bool, ComputeRepositoryError>;
    async fn fail_runtime_operation(
        &self,
        claim: &RuntimeOperationTaskClaim,
        failure: RuntimeProviderError,
    ) -> Result<bool, ComputeRepositoryError>;
}

#[derive(Debug)]
pub struct InMemoryComputeRepository {
    nodes: RwLock<HashMap<(String, String), ComputeNode>>,
    offerings: RwLock<HashMap<(String, String), ComputeOffering>>,
    instances: RwLock<HashMap<(String, String), ComputeInstance>>,
    allocations: RwLock<HashMap<(String, String), ComputeAllocation>>,
    runtime_operations: RwLock<HashMap<(String, String), RuntimeOperationTask>>,
    resource_quotas: RwLock<HashMap<(String, Option<String>), ComputeResourceQuota>>,
    images: RwLock<HashMap<(String, String), ComputeImage>>,
    resource_pools: RwLock<HashMap<(String, String), ComputeResourcePool>>,
    provisioning_lock: Mutex<()>,
}

impl InMemoryComputeRepository {
    pub fn new() -> Self {
        Self {
            nodes: RwLock::new(HashMap::new()),
            offerings: RwLock::new(HashMap::new()),
            instances: RwLock::new(HashMap::new()),
            allocations: RwLock::new(HashMap::new()),
            runtime_operations: RwLock::new(HashMap::new()),
            resource_quotas: RwLock::new(HashMap::new()),
            images: RwLock::new(HashMap::new()),
            resource_pools: RwLock::new(HashMap::new()),
            provisioning_lock: Mutex::new(()),
        }
    }

    fn read_guard<'a, T>(lock: &'a RwLock<T>) -> std::sync::RwLockReadGuard<'a, T> {
        // Standard poison-recovery idiom: the domain data structures have no
        // intra-item invariants that a panic while holding the lock could
        // invalidate, so re-entering the lock is safe.
        lock.read().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn write_guard<'a, T>(lock: &'a RwLock<T>) -> std::sync::RwLockWriteGuard<'a, T> {
        lock.write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl Default for InMemoryComputeRepository {
    fn default() -> Self {
        Self {
            nodes: RwLock::new(HashMap::new()),
            offerings: RwLock::new(HashMap::new()),
            instances: RwLock::new(HashMap::new()),
            allocations: RwLock::new(HashMap::new()),
            runtime_operations: RwLock::new(HashMap::new()),
            resource_quotas: RwLock::new(HashMap::new()),
            images: RwLock::new(HashMap::new()),
            resource_pools: RwLock::new(HashMap::new()),
            provisioning_lock: Mutex::new(()),
        }
    }
}

#[async_trait]
impl ComputeRepository for InMemoryComputeRepository {
    async fn provision(
        &self,
        request: ComputeProvisionRequest,
    ) -> Result<ComputeProvisionedResources, ComputeRepositoryError> {
        request
            .validate()
            .map_err(|_| ComputeRepositoryError::InvalidRuntimeOperation)?;
        let _provisioning_guard = self
            .provisioning_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let existing_task = {
            let operations = Self::read_guard(&self.runtime_operations);
            operations
                .values()
                .find(|task| {
                    task.tenant_id == request.tenant_id
                        && (task.operation_id == request.operation_id
                            || task.request.context.idempotency_key == request.idempotency_key)
                })
                .cloned()
        };
        if let Some(task) = existing_task {
            let expected = request
                .runtime_request(&task.request.node_id)
                .map_err(|_| ComputeRepositoryError::InvalidRuntimeOperation)?;
            if task.request != expected {
                return Err(ComputeRepositoryError::IdempotencyConflict);
            }
            let instance = Self::read_guard(&self.instances)
                .get(&(request.tenant_id.clone(), request.instance_id.clone()))
                .cloned()
                .ok_or(ComputeRepositoryError::ProvisioningConflict)?;
            let allocation = Self::read_guard(&self.allocations)
                .get(&(request.tenant_id.clone(), request.allocation_id.clone()))
                .cloned()
                .ok_or(ComputeRepositoryError::ProvisioningConflict)?;
            return Ok(ComputeProvisionedResources {
                instance,
                allocation,
                runtime_task: task,
            });
        }

        let nodes = Self::read_guard(&self.nodes);
        let instances = Self::read_guard(&self.instances);
        let quotas = Self::read_guard(&self.resource_quotas);
        let active_states = ["pending", "running", "stopping", "stopped"];
        let exceeds_quota = |quota: &ComputeResourceQuota| {
            let in_scope = |instance: &&ComputeInstance| {
                instance.tenant_id == request.tenant_id
                    && instance.deleted_at.is_none()
                    && active_states.contains(&instance.state.as_str())
                    && quota
                        .project_id
                        .as_deref()
                        .is_none_or(|project_id| instance.project_id.as_deref() == Some(project_id))
            };
            let mut used_instances = 0_i128;
            let mut used_vcpu = 0_i128;
            let mut used_memory_mb = 0_i128;
            let mut used_disk_mb = 0_i128;
            let mut used_gpu_count = 0_i128;
            for instance in instances.values().filter(in_scope) {
                used_instances += 1;
                used_vcpu += i128::from(instance.vcpu);
                used_memory_mb += i128::from(instance.memory_mb);
                used_disk_mb += i128::from(instance.disk_mb);
                used_gpu_count += i128::from(instance.gpu_count);
            }
            used_instances + 1 > i128::from(quota.max_instances)
                || used_vcpu + i128::from(request.vcpu) > i128::from(quota.max_vcpu)
                || used_memory_mb + i128::from(request.memory_mb) > i128::from(quota.max_memory_mb)
                || used_disk_mb + i128::from(request.disk_mb) > i128::from(quota.max_disk_mb)
                || used_gpu_count + i128::from(request.gpu_count)
                    > i128::from(quota.max_gpu_count)
        };
        let tenant_quota_exceeded = quotas
            .get(&(request.tenant_id.clone(), None))
            .is_some_and(exceeds_quota);
        let project_quota_exceeded = request.project_id.as_ref().is_some_and(|project_id| {
            quotas
                .get(&(request.tenant_id.clone(), Some(project_id.clone())))
                .is_some_and(exceeds_quota)
        });
        if tenant_quota_exceeded || project_quota_exceeded {
            return Err(ComputeRepositoryError::QuotaExceeded);
        }
        let mut candidates: Vec<&ComputeNode> = nodes
            .values()
            .filter(|node| {
                node.tenant_id == request.tenant_id
                    && node.is_scheduler_eligible()
                    && request
                        .node_id
                        .as_deref()
                        .is_none_or(|node_id| node.node_id == node_id)
                    && request
                        .node_kind
                        .as_deref()
                        .map_or(node.node_kind == request.provider_type, |kind| {
                            node.node_kind == kind
                        })
                    && request
                        .region
                        .as_deref()
                        .is_none_or(|region| node.region.as_deref() == Some(region))
                    && request
                        .availability_zone
                        .as_deref()
                        .is_none_or(|zone| node.availability_zone.as_deref() == Some(zone))
                    && node.architecture == request.architecture
                    && node.gpu_count >= request.gpu_count
                    && (request.gpu_count == 0
                        || request.gpu_type.as_deref() == node.gpu_type.as_deref())
                    && (node.assurance_capabilities.is_empty()
                        || node
                            .assurance_capabilities
                            .contains(&request.assurance_level))
            })
            .collect();
        candidates.sort_by_key(|node| node.node_id.clone());
        let selected = candidates.into_iter().find(|node| {
            let occupied: Vec<&ComputeInstance> = instances
                .values()
                .filter(|instance| {
                    instance.node_id.as_deref() == Some(node.node_id.as_str())
                        && instance.tenant_id == node.tenant_id
                        && matches!(
                            instance.state.as_str(),
                            "pending" | "running" | "stopping" | "stopped"
                        )
                })
                .collect();
            let used_units = i32::try_from(occupied.len()).unwrap_or(i32::MAX);
            let used_vcpu = occupied
                .iter()
                .map(|instance| i64::from(instance.vcpu))
                .sum::<i64>();
            let used_memory = occupied
                .iter()
                .map(|instance| instance.memory_mb)
                .sum::<i64>();
            let used_disk = occupied
                .iter()
                .map(|instance| instance.disk_mb)
                .sum::<i64>();
            let used_gpu = occupied
                .iter()
                .map(|instance| i64::from(instance.gpu_count))
                .sum::<i64>();
            used_units < node.max_units
                && used_vcpu + i64::from(request.vcpu) <= i64::from(node.capacity_vcpu)
                && used_memory + request.memory_mb <= node.capacity_memory_mb
                && used_disk + request.disk_mb <= node.capacity_disk_mb
                && used_gpu + i64::from(request.gpu_count) <= i64::from(node.gpu_count)
        });
        let selected = selected.ok_or(ComputeRepositoryError::NoCapacity)?;
        let runtime_request = request
            .runtime_request(&selected.node_id)
            .map_err(|_| ComputeRepositoryError::InvalidRuntimeOperation)?;
        let now = time::OffsetDateTime::now_utc()
            .format(&time::format_description::well_known::Rfc3339)
            .map_err(|error| ComputeRepositoryError::operation_failed("provision_clock", error))?;
        let effective_target = request
            .requested_target
            .clone()
            .unwrap_or_else(|| "in_process".to_owned());
        if !matches!(effective_target.as_str(), "in_process" | "cloud" | "host") {
            return Err(ComputeRepositoryError::InvalidRuntimeOperation);
        }
        let instance = ComputeInstance {
            tenant_id: request.tenant_id.clone(),
            instance_id: request.instance_id.clone(),
            owned_by: request.subject_id.clone(),
            purpose: request.purpose.clone(),
            offering_id: request.offering_id.clone(),
            node_id: Some(selected.node_id.clone()),
            project_id: request.project_id.clone(),
            availability_zone: request
                .availability_zone
                .clone()
                .or_else(|| selected.availability_zone.clone()),
            architecture: request.architecture.clone(),
            image_id: request.image_id.clone(),
            provider_instance_id: None,
            provider_type: request.provider_type.clone(),
            vcpu: request.vcpu,
            memory_mb: request.memory_mb,
            disk_mb: request.disk_mb,
            gpu_count: request.gpu_count,
            gpu_type: request.gpu_type.clone(),
            assurance_level: request.assurance_level.clone(),
            state: "pending".to_owned(),
            state_reason: Some("launch_requested".to_owned()),
            termination_protection: false,
            tags: request.tags.clone(),
            expires_at: None,
            renewed_until: None,
            launched_at: None,
            stopped_at: None,
            terminated_at: None,
            endpoints: Vec::new(),
            metrics: serde_json::Value::Object(serde_json::Map::new()),
            workspace_ref: None,
            last_failure: None,
            version: 0,
            created_at: now.clone(),
            updated_at: now.clone(),
            deleted_at: None,
        };
        let allocation = ComputeAllocation {
            tenant_id: request.tenant_id.clone(),
            allocation_id: request.allocation_id.clone(),
            consumer_domain: request.consumer_domain.clone(),
            consumer_ref: request.consumer_ref.clone(),
            instance_id: Some(request.instance_id.clone()),
            node_id: Some(selected.node_id.clone()),
            requested_target: request.requested_target.clone(),
            effective_target,
            allocation_state: "allocating".to_owned(),
            lease_owner: Some(request.subject_id.clone()),
            lease_expires_at: request.lease_expires_at.clone(),
            fencing_generation: 0,
            is_current: true,
            version: 0,
            created_at: now.clone(),
            updated_at: now,
        };
        if Self::read_guard(&self.allocations)
            .values()
            .any(|allocation| {
                allocation.tenant_id == request.tenant_id
                    && allocation.is_current
                    && allocation.consumer_domain == request.consumer_domain
                    && allocation.consumer_ref == request.consumer_ref
            })
        {
            return Err(ComputeRepositoryError::ProvisioningConflict);
        }
        let task = RuntimeOperationTask {
            tenant_id: request.tenant_id.clone(),
            task_id: request.task_id.clone(),
            operation_id: request.operation_id.clone(),
            request: runtime_request,
            state: RuntimeOperationTaskState::Queued,
            observation: None,
            failure: None,
            lease_generation: 0,
            attempts: 0,
            worker_id: None,
            lease_expires_at_unix_ms: None,
        };
        drop(instances);
        drop(nodes);
        Self::write_guard(&self.instances).insert(
            (request.tenant_id.clone(), request.instance_id.clone()),
            instance.clone(),
        );
        Self::write_guard(&self.allocations).insert(
            (request.tenant_id.clone(), request.allocation_id.clone()),
            allocation.clone(),
        );
        Self::write_guard(&self.runtime_operations)
            .insert((request.tenant_id, request.operation_id), task.clone());
        Ok(ComputeProvisionedResources {
            instance,
            allocation,
            runtime_task: task,
        })
    }

    async fn upsert_resource_quota(
        &self,
        quota: ComputeResourceQuota,
    ) -> Result<(), ComputeRepositoryError> {
        if !quota.validate() {
            return Err(ComputeRepositoryError::InvalidResourceQuota);
        }
        let _provisioning_guard = self
            .provisioning_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let key = (quota.tenant_id.clone(), quota.project_id.clone());
        Self::write_guard(&self.resource_quotas).insert(key, quota);
        Ok(())
    }

    async fn upsert_node(&self, node: ComputeNode) -> Result<(), ComputeRepositoryError> {
        let key = (node.tenant_id.clone(), node.node_id.clone());
        Self::write_guard(&self.nodes).insert(key, node);
        Ok(())
    }

    async fn get_node(
        &self,
        tenant_id: &str,
        node_id: &str,
    ) -> Result<Option<ComputeNode>, ComputeRepositoryError> {
        Ok(Self::read_guard(&self.nodes)
            .get(&(tenant_id.to_string(), node_id.to_string()))
            .cloned())
    }

    async fn list_eligible_nodes(
        &self,
        tenant_id: &str,
        node_kind: Option<&str>,
    ) -> Result<Vec<ComputeNode>, ComputeRepositoryError> {
        let nodes = Self::read_guard(&self.nodes);
        let mut rows: Vec<ComputeNode> = nodes
            .iter()
            .filter(|((t, _), n)| {
                t == tenant_id
                    && n.is_scheduler_eligible()
                    && node_kind.is_none_or(|k| n.node_kind == k)
            })
            .map(|(_, n)| n.clone())
            .collect();
        rows.sort_by_key(|n| std::cmp::Reverse(n.max_units));
        Ok(rows)
    }

    async fn upsert_offering(
        &self,
        offering: ComputeOffering,
    ) -> Result<(), ComputeRepositoryError> {
        let key = (offering.tenant_id.clone(), offering.offering_id.clone());
        Self::write_guard(&self.offerings).insert(key, offering);
        Ok(())
    }

    async fn get_offering(
        &self,
        tenant_id: &str,
        offering_id: &str,
    ) -> Result<Option<ComputeOffering>, ComputeRepositoryError> {
        Ok(Self::read_guard(&self.offerings)
            .get(&(tenant_id.to_string(), offering_id.to_string()))
            .cloned())
    }

    async fn upsert_instance(
        &self,
        instance: ComputeInstance,
    ) -> Result<(), ComputeRepositoryError> {
        let key = (instance.tenant_id.clone(), instance.instance_id.clone());
        Self::write_guard(&self.instances).insert(key, instance);
        Ok(())
    }

    async fn get_instance(
        &self,
        tenant_id: &str,
        instance_id: &str,
    ) -> Result<Option<ComputeInstance>, ComputeRepositoryError> {
        Ok(Self::read_guard(&self.instances)
            .get(&(tenant_id.to_string(), instance_id.to_string()))
            .cloned())
    }

    async fn upsert_allocation(
        &self,
        allocation: ComputeAllocation,
    ) -> Result<(), ComputeRepositoryError> {
        let key = (
            allocation.tenant_id.clone(),
            allocation.allocation_id.clone(),
        );
        Self::write_guard(&self.allocations).insert(key, allocation);
        Ok(())
    }

    async fn get_allocation(
        &self,
        tenant_id: &str,
        allocation_id: &str,
    ) -> Result<Option<ComputeAllocation>, ComputeRepositoryError> {
        Ok(Self::read_guard(&self.allocations)
            .get(&(tenant_id.to_string(), allocation_id.to_string()))
            .cloned())
    }

    async fn compare_and_set_allocation_state(
        &self,
        tenant_id: &str,
        allocation_id: &str,
        expected_version: i64,
        new_state: &str,
        updated_at: &str,
    ) -> Result<bool, ComputeRepositoryError> {
        let mut allocations = Self::write_guard(&self.allocations);
        let Some(allocation) =
            allocations.get_mut(&(tenant_id.to_owned(), allocation_id.to_owned()))
        else {
            return Ok(false);
        };
        if allocation.version != expected_version {
            return Ok(false);
        }
        allocation.allocation_state = new_state.to_owned();
        allocation.version += 1;
        allocation.updated_at = updated_at.to_owned();
        Ok(true)
    }

    async fn list_expired_allocations(
        &self,
        tenant_id: &str,
        as_of: &str,
        limit: usize,
    ) -> Result<Vec<ComputeAllocation>, ComputeRepositoryError> {
        let allocations = Self::read_guard(&self.allocations);
        let mut rows: Vec<ComputeAllocation> = allocations
            .iter()
            .filter(|((tenant, _), a)| tenant == tenant_id && a.is_expired(as_of))
            .map(|(_, a)| a.clone())
            .collect();
        rows.sort_by(|a, b| a.lease_expires_at.cmp(&b.lease_expires_at));
        rows.truncate(limit);
        Ok(rows)
    }

    async fn upsert_image(&self, image: ComputeImage) -> Result<(), ComputeRepositoryError> {
        if image.image_reference.is_empty() || !image.metadata.is_object() {
            return Err(ComputeRepositoryError::InvalidImage);
        }
        Self::write_guard(&self.images).insert(
            (image.tenant_id.clone(), image.image_id.clone()),
            image,
        );
        Ok(())
    }

    async fn get_image(
        &self,
        tenant_id: &str,
        image_id: &str,
    ) -> Result<Option<ComputeImage>, ComputeRepositoryError> {
        Ok(Self::read_guard(&self.images)
            .get(&(tenant_id.to_owned(), image_id.to_owned()))
            .filter(|image| image.deleted_at.is_none())
            .cloned())
    }

    async fn list_images(
        &self,
        tenant_id: &str,
        filter: &CatalogFilter,
    ) -> Result<(Vec<ComputeImage>, i64), ComputeRepositoryError> {
        let images = Self::read_guard(&self.images);
        let mut rows: Vec<ComputeImage> = images
            .iter()
            .filter(|((tenant, _), image)| {
                tenant == tenant_id
                    && image.deleted_at.is_none()
                    && filter
                        .status
                        .as_deref()
                        .is_none_or(|status| image.status == status)
                    && filter
                        .provider_type
                        .as_deref()
                        .is_none_or(|provider| image.provider_type == provider)
                    && filter
                        .architecture
                        .as_deref()
                        .is_none_or(|architecture| image.architecture == architecture)
            })
            .map(|(_, image)| image.clone())
            .collect();
        rows.sort_by(|a, b| a.image_id.cmp(&b.image_id));
        let total = i64::try_from(rows.len()).unwrap_or(i64::MAX);
        let offset = usize::try_from(filter.offset).unwrap_or(usize::MAX);
        let limit = usize::try_from(filter.limit).unwrap_or(0);
        Ok((rows.into_iter().skip(offset).take(limit).collect(), total))
    }

    async fn upsert_resource_pool(
        &self,
        pool: ComputeResourcePool,
    ) -> Result<(), ComputeRepositoryError> {
        if pool.pool_id.trim().is_empty()
            || pool.region.trim().is_empty()
            || !pool.metadata.is_object()
        {
            return Err(ComputeRepositoryError::InvalidResourcePool);
        }
        Self::write_guard(&self.resource_pools).insert(
            (pool.tenant_id.clone(), pool.pool_id.clone()),
            pool,
        );
        Ok(())
    }

    async fn get_resource_pool(
        &self,
        tenant_id: &str,
        pool_id: &str,
    ) -> Result<Option<ComputeResourcePool>, ComputeRepositoryError> {
        Ok(Self::read_guard(&self.resource_pools)
            .get(&(tenant_id.to_owned(), pool_id.to_owned()))
            .filter(|pool| pool.deleted_at.is_none())
            .cloned())
    }

    async fn list_resource_pools(
        &self,
        tenant_id: &str,
        filter: &CatalogFilter,
    ) -> Result<(Vec<ComputeResourcePool>, i64), ComputeRepositoryError> {
        let pools = Self::read_guard(&self.resource_pools);
        let mut rows: Vec<ComputeResourcePool> = pools
            .iter()
            .filter(|((tenant, _), pool)| {
                tenant == tenant_id
                    && pool.deleted_at.is_none()
                    && filter
                        .status
                        .as_deref()
                        .is_none_or(|status| pool.status == status)
                    && filter
                        .provider_type
                        .as_deref()
                        .is_none_or(|provider| pool.provider_type == provider)
            })
            .map(|(_, pool)| pool.clone())
            .collect();
        rows.sort_by(|a, b| a.pool_id.cmp(&b.pool_id));
        let total = i64::try_from(rows.len()).unwrap_or(i64::MAX);
        let offset = usize::try_from(filter.offset).unwrap_or(usize::MAX);
        let limit = usize::try_from(filter.limit).unwrap_or(0);
        Ok((rows.into_iter().skip(offset).take(limit).collect(), total))
    }

    async fn list_offerings(
        &self,
        tenant_id: &str,
        filter: &CatalogFilter,
    ) -> Result<(Vec<ComputeOffering>, i64), ComputeRepositoryError> {
        let offerings = Self::read_guard(&self.offerings);
        let mut rows: Vec<ComputeOffering> = offerings
            .iter()
            .filter(|((tenant, _), offering)| {
                tenant == tenant_id
                    && offering.deleted_at.is_none()
                    && filter
                        .status
                        .as_deref()
                        .is_none_or(|status| offering.status == status)
                    && filter
                        .provider_type
                        .as_deref()
                        .is_none_or(|provider| offering.provider_type == provider)
                    && filter
                        .architecture
                        .as_deref()
                        .is_none_or(|architecture| offering.architecture == architecture)
                    && filter
                        .virtualization_type
                        .as_deref()
                        .is_none_or(|kind| offering.virtualization_type == kind)
            })
            .map(|(_, offering)| offering.clone())
            .collect();
        rows.sort_by(|a, b| a.offering_id.cmp(&b.offering_id));
        let total = i64::try_from(rows.len()).unwrap_or(i64::MAX);
        let offset = usize::try_from(filter.offset).unwrap_or(usize::MAX);
        let limit = usize::try_from(filter.limit).unwrap_or(0);
        Ok((rows.into_iter().skip(offset).take(limit).collect(), total))
    }

    async fn list_instances(
        &self,
        tenant_id: &str,
        filter: &ListInstancesFilter,
    ) -> Result<(Vec<ComputeInstance>, i64), ComputeRepositoryError> {
        let instances = Self::read_guard(&self.instances);
        let mut rows: Vec<ComputeInstance> = instances
            .iter()
            .filter(|((tenant, _), instance)| {
                tenant == tenant_id
                    && instance.deleted_at.is_none()
                    && filter
                        .owner
                        .as_deref()
                        .is_none_or(|owner| instance.owned_by == owner)
                    && filter
                        .state
                        .as_deref()
                        .is_none_or(|state| instance.state == state)
                    && filter
                        .availability_zone
                        .as_deref()
                        .is_none_or(|zone| instance.availability_zone.as_deref() == Some(zone))
                    && filter.instance_type_id.as_deref().is_none_or(|offering| {
                        instance.offering_id.as_deref() == Some(offering)
                    })
            })
            .map(|(_, instance)| instance.clone())
            .collect();
        rows.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then_with(|| a.instance_id.cmp(&b.instance_id))
        });
        let total = i64::try_from(rows.len()).unwrap_or(i64::MAX);
        let offset = usize::try_from(filter.offset).unwrap_or(usize::MAX);
        let limit = usize::try_from(filter.limit).unwrap_or(0);
        Ok((rows.into_iter().skip(offset).take(limit).collect(), total))
    }

    async fn enqueue_instance_operation(
        &self,
        reservation: InstanceOperationReservation,
    ) -> Result<(ComputeInstance, RuntimeOperationTask), ComputeRepositoryError> {
        let _provisioning_guard = self
            .provisioning_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let request = reservation.request.clone();
        let key = (
            request.context.tenant_id.clone(),
            request.context.operation_id.clone(),
        );
        {
            let operations = Self::read_guard(&self.runtime_operations);
            if let Some(existing) = operations.get(&key) {
                if existing.request != request {
                    return Err(ComputeRepositoryError::IdempotencyConflict);
                }
                let instance = Self::read_guard(&self.instances)
                    .get(&(reservation.tenant_id.clone(), reservation.instance_id.clone()))
                    .cloned()
                    .ok_or(ComputeRepositoryError::NotFound)?;
                return Ok((instance, existing.clone()));
            }
            if operations.values().any(|existing| {
                existing.tenant_id == request.context.tenant_id
                    && existing.request.context.idempotency_key
                        == request.context.idempotency_key
                    && existing.operation_id != request.context.operation_id
            }) {
                return Err(ComputeRepositoryError::IdempotencyConflict);
            }
        }
        let updated_instance = {
            let mut instances = Self::write_guard(&self.instances);
            let instance = instances
                .get_mut(&(reservation.tenant_id.clone(), reservation.instance_id.clone()))
                .ok_or(ComputeRepositoryError::NotFound)?;
            if instance.deleted_at.is_some()
                || instance.version != reservation.expected_version
                || instance.state != reservation.expected_state
            {
                return Err(ComputeRepositoryError::InvalidInstanceState);
            }
            let now = now_rfc3339()?;
            instance.state = reservation.next_state;
            instance.state_reason = Some(reservation.state_reason);
            instance.version += 1;
            instance.updated_at = now;
            instance.clone()
        };
        let task = RuntimeOperationTask {
            tenant_id: request.context.tenant_id.clone(),
            task_id: request.context.task_id.clone(),
            operation_id: request.context.operation_id.clone(),
            request,
            state: RuntimeOperationTaskState::Queued,
            observation: None,
            failure: None,
            lease_generation: 0,
            attempts: 0,
            worker_id: None,
            lease_expires_at_unix_ms: None,
        };
        Self::write_guard(&self.runtime_operations).insert(key, task.clone());
        Ok((updated_instance, task))
    }

    async fn enqueue_runtime_operation(
        &self,
        request: RuntimeOperationRequest,
    ) -> Result<RuntimeOperationTask, ComputeRepositoryError> {
        let key = (
            request.context.tenant_id.clone(),
            request.context.operation_id.clone(),
        );
        let mut operations = Self::write_guard(&self.runtime_operations);
        if let Some(existing) = operations.get(&key) {
            if existing.request != request {
                return Err(ComputeRepositoryError::IdempotencyConflict);
            }
            return Ok(existing.clone());
        }
        if operations.values().any(|existing| {
            existing.tenant_id == request.context.tenant_id
                && existing.request.context.idempotency_key == request.context.idempotency_key
                && existing.operation_id != request.context.operation_id
        }) {
            return Err(ComputeRepositoryError::IdempotencyConflict);
        }
        let task = RuntimeOperationTask {
            tenant_id: request.context.tenant_id.clone(),
            task_id: request.context.task_id.clone(),
            operation_id: request.context.operation_id.clone(),
            request,
            state: RuntimeOperationTaskState::Queued,
            observation: None,
            failure: None,
            lease_generation: 0,
            attempts: 0,
            worker_id: None,
            lease_expires_at_unix_ms: None,
        };
        operations.insert(key, task.clone());
        Ok(task)
    }

    async fn get_runtime_operation(
        &self,
        tenant_id: &str,
        operation_id: &str,
    ) -> Result<Option<RuntimeOperationTask>, ComputeRepositoryError> {
        Ok(Self::read_guard(&self.runtime_operations)
            .get(&(tenant_id.to_owned(), operation_id.to_owned()))
            .cloned())
    }

    async fn claim_next_runtime_operation(
        &self,
        worker_id: &str,
    ) -> Result<Option<RuntimeOperationTaskClaim>, ComputeRepositoryError> {
        let now = unix_time_millis()?;
        let mut operations = Self::write_guard(&self.runtime_operations);
        for task in operations.values_mut() {
            if task.state == RuntimeOperationTaskState::Running
                && task
                    .lease_expires_at_unix_ms
                    .is_some_and(|expires| expires <= now)
            {
                task.state = RuntimeOperationTaskState::OutcomeUnknown;
                task.failure = Some(RuntimeProviderError::OutcomeUnknown);
                task.worker_id = None;
                task.lease_expires_at_unix_ms = None;
                task.lease_generation += 1;
            }
            if task.state == RuntimeOperationTaskState::Queued
                && task.request.context.deadline_unix_ms <= now
            {
                task.state = RuntimeOperationTaskState::Failed;
                task.failure = Some(RuntimeProviderError::DeadlineExceededBeforeExecution);
            }
        }
        let next_key = operations
            .iter()
            .filter(|(_, task)| task.state == RuntimeOperationTaskState::Queued)
            .map(|(key, _)| key.clone())
            .min();
        let Some(key) = next_key else {
            return Ok(None);
        };
        let task = operations.get_mut(&key).ok_or_else(|| {
            ComputeRepositoryError::invalid_stored_data(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "claimed runtime operation disappeared",
            ))
        })?;
        task.state = RuntimeOperationTaskState::Running;
        task.lease_generation += 1;
        task.attempts += 1;
        task.worker_id = Some(worker_id.to_owned());
        let lease_expiry = task.request.context.deadline_unix_ms;
        task.lease_expires_at_unix_ms = Some(lease_expiry);
        Ok(Some(RuntimeOperationTaskClaim {
            tenant_id: task.tenant_id.clone(),
            operation_id: task.operation_id.clone(),
            worker_id: worker_id.to_owned(),
            lease_generation: task.lease_generation,
            lease_expires_at_unix_ms: lease_expiry,
            request: task.request.clone(),
        }))
    }

    async fn complete_runtime_operation(
        &self,
        claim: &RuntimeOperationTaskClaim,
        observation: RuntimeOperationObservation,
    ) -> Result<bool, ComputeRepositoryError> {
        validate_runtime_operation_observation(&claim.request, &observation)
            .map_err(|_| ComputeRepositoryError::InvalidRuntimeOperation)?;
        let _provisioning_guard = self
            .provisioning_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut operations = Self::write_guard(&self.runtime_operations);
        let Some(task) = operations.get_mut(&(claim.tenant_id.clone(), claim.operation_id.clone()))
        else {
            return Ok(false);
        };
        if !task_lease_matches(task, claim)? {
            return Ok(false);
        }
        let lifecycle = successful_lifecycle_state(&claim.request, &observation);
        task.state = RuntimeOperationTaskState::Succeeded;
        task.observation = Some(observation.clone());
        task.failure = None;
        task.worker_id = None;
        task.lease_expires_at_unix_ms = None;
        if let Some((instance_state, allocation_state, state_reason)) = lifecycle {
            let now = now_rfc3339()?;
            if let Some(instance) = Self::write_guard(&self.instances)
                .get_mut(&(claim.tenant_id.clone(), claim.request.instance_id.clone()))
            {
                instance.state = instance_state.to_owned();
                instance.state_reason = Some(state_reason.to_owned());
                if observation.provider_instance_id.is_some() {
                    instance.provider_instance_id = observation.provider_instance_id.clone();
                }
                match instance_state {
                    "running" => {
                        instance.launched_at.get_or_insert_with(|| now.clone());
                        instance.stopped_at = None;
                    }
                    "stopped" => instance.stopped_at = Some(now.clone()),
                    "terminated" => instance.terminated_at = Some(now.clone()),
                    _ => {}
                }
                instance.last_failure = None;
                instance.version += 1;
                instance.updated_at = now;
            }
            if let Some(allocation) =
                Self::write_guard(&self.allocations)
                    .values_mut()
                    .find(|allocation| {
                        allocation.tenant_id == claim.tenant_id
                            && allocation.instance_id.as_deref()
                                == Some(claim.request.instance_id.as_str())
                            && allocation.is_current
                    })
            {
                allocation.allocation_state = allocation_state.to_owned();
                allocation.fencing_generation = allocation
                    .fencing_generation
                    .max(claim.request.context.fencing_generation);
                allocation.version += 1;
            }
        }
        Ok(true)
    }

    async fn fail_runtime_operation(
        &self,
        claim: &RuntimeOperationTaskClaim,
        failure: RuntimeProviderError,
    ) -> Result<bool, ComputeRepositoryError> {
        let _provisioning_guard = self
            .provisioning_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut operations = Self::write_guard(&self.runtime_operations);
        let Some(task) = operations.get_mut(&(claim.tenant_id.clone(), claim.operation_id.clone()))
        else {
            return Ok(false);
        };
        if !task_lease_matches(task, claim)? {
            return Ok(false);
        }
        task.state = if failure == RuntimeProviderError::OutcomeUnknown {
            RuntimeOperationTaskState::OutcomeUnknown
        } else {
            RuntimeOperationTaskState::Failed
        };
        task.failure = Some(failure);
        task.worker_id = None;
        task.lease_expires_at_unix_ms = None;
        if failure != RuntimeProviderError::OutcomeUnknown {
            let now = now_rfc3339()?;
            if let Some(instance) = Self::write_guard(&self.instances)
                .get_mut(&(claim.tenant_id.clone(), claim.request.instance_id.clone()))
            {
                instance.state = "failed".to_owned();
                instance.state_reason = Some("provider_failure".to_owned());
                instance.last_failure = Some(failure_code_label(failure).to_owned());
                instance.version += 1;
                instance.updated_at = now;
            }
            if let Some(allocation) =
                Self::write_guard(&self.allocations)
                    .values_mut()
                    .find(|allocation| {
                        allocation.tenant_id == claim.tenant_id
                            && allocation.instance_id.as_deref()
                                == Some(claim.request.instance_id.as_str())
                            && allocation.is_current
                    })
            {
                allocation.allocation_state = "failed".to_owned();
                allocation.fencing_generation = allocation
                    .fencing_generation
                    .max(claim.request.context.fencing_generation);
                allocation.version += 1;
            }
        }
        Ok(true)
    }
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

fn failure_code_label(failure: RuntimeProviderError) -> &'static str {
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

fn now_rfc3339() -> Result<String, ComputeRepositoryError> {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .map_err(|error| ComputeRepositoryError::operation_failed("compute_clock", error))
}

fn task_lease_matches(
    task: &RuntimeOperationTask,
    claim: &RuntimeOperationTaskClaim,
) -> Result<bool, ComputeRepositoryError> {
    let now = unix_time_millis()?;
    Ok(task.state == RuntimeOperationTaskState::Running
        && task.worker_id.as_deref() == Some(claim.worker_id.as_str())
        && task.lease_generation == claim.lease_generation
        && task
            .lease_expires_at_unix_ms
            .is_some_and(|expires| expires > now))
}

fn unix_time_millis() -> Result<i64, ComputeRepositoryError> {
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|error| ComputeRepositoryError::operation_failed("runtime_task_clock", error))?
        .as_millis();
    i64::try_from(millis)
        .map_err(|error| ComputeRepositoryError::operation_failed("runtime_task_clock", error))
}
