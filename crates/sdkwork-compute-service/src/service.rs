//! Compute service: high-level operations over the compute domain.

use std::sync::Arc;

use crate::error::ComputeRepositoryError;
use crate::lifecycle_task::{
    RuntimeOperationTask, RuntimeOperationTaskState, RuntimeWorkloadAuthorizationRequest,
};
use crate::model::{ComputeAllocation, ComputeInstance, ComputeNode, ComputeResourceQuota};
use crate::provisioning::{ComputeProvisionRequest, ComputeProvisionedResources};
use crate::repository::ComputeRepository;
use crate::runtime_provider::{
    validate_runtime_operation_request, RuntimeOperation, RuntimeOperationOutcome,
    RuntimeOperationRequest,
};

/// High-level compute service operating over a [`ComputeRepository`] port.
/// Test/lightweight deployments inject [`InMemoryComputeRepository`];
/// production injects the sqlx-backed implementation — the service logic is
/// repository-agnostic (sandbox-module pattern: `Arc<dyn Trait>`).
///
/// Methods are async because the production port is async (sqlx); the
/// in-memory implementation completes immediately.
pub struct ComputeService {
    repo: Arc<dyn ComputeRepository>,
}

impl ComputeService {
    pub fn new(repo: Arc<dyn ComputeRepository>) -> Self {
        Self { repo }
    }

    pub async fn register_node(&self, node: ComputeNode) -> Result<(), ComputeRepositoryError> {
        self.repo.upsert_node(node).await
    }

    pub async fn get_node(
        &self,
        tenant_id: &str,
        node_id: &str,
    ) -> Result<Option<ComputeNode>, ComputeRepositoryError> {
        self.repo.get_node(tenant_id, node_id).await
    }

    pub async fn list_eligible_nodes(
        &self,
        tenant_id: &str,
        node_kind: Option<&str>,
    ) -> Result<Vec<ComputeNode>, ComputeRepositoryError> {
        self.repo.list_eligible_nodes(tenant_id, node_kind).await
    }

    pub async fn create_instance(
        &self,
        instance: ComputeInstance,
    ) -> Result<(), ComputeRepositoryError> {
        self.repo.upsert_instance(instance).await
    }

    /// Atomically selects capacity, reserves an instance/allocation, and queues
    /// the Compute-owned provider Create operation.
    pub async fn provision(
        &self,
        request: ComputeProvisionRequest,
    ) -> Result<ComputeProvisionedResources, ComputeRepositoryError> {
        request
            .validate()
            .map_err(|_| ComputeRepositoryError::InvalidRuntimeOperation)?;
        self.repo.provision(request).await
    }

    /// Configures tenant-wide or project-scoped resource limits.
    pub async fn configure_resource_quota(
        &self,
        quota: ComputeResourceQuota,
    ) -> Result<(), ComputeRepositoryError> {
        if !quota.validate() {
            return Err(ComputeRepositoryError::InvalidResourceQuota);
        }
        self.repo.upsert_resource_quota(quota).await
    }

    /// Persists an authorized provider operation before a worker can execute it.
    /// Repeating the same operation and idempotency identity returns its current
    /// durable task state. Reusing either identity for different request content
    /// is rejected by the repository.
    ///
    /// # Errors
    ///
    /// Returns `InvalidRuntimeOperation` for malformed identity/deadline
    /// context and `IdempotencyConflict` for an operation identity conflict.
    pub async fn enqueue_runtime_operation(
        &self,
        request: RuntimeOperationRequest,
    ) -> Result<RuntimeOperationTask, ComputeRepositoryError> {
        validate_runtime_operation_request(&request)
            .map_err(|_| ComputeRepositoryError::InvalidRuntimeOperation)?;
        self.repo.enqueue_runtime_operation(request).await
    }

    /// Reads a tenant-scoped durable runtime operation.
    pub async fn get_runtime_operation(
        &self,
        tenant_id: &str,
        operation_id: &str,
    ) -> Result<Option<RuntimeOperationTask>, ComputeRepositoryError> {
        self.repo
            .get_runtime_operation(tenant_id, operation_id)
            .await
    }

    /// Resolves one Compute-owned task for an authenticated service caller.
    ///
    /// Tenant scope comes from the IAM service principal at the HTTP boundary.
    /// Both opaque resource identifiers must resolve to the same persisted task.
    pub async fn get_runtime_operation_for_task(
        &self,
        tenant_id: &str,
        task_id: &str,
        operation_id: &str,
    ) -> Result<Option<RuntimeOperationTask>, ComputeRepositoryError> {
        if tenant_id.trim().is_empty()
            || task_id.trim().is_empty()
            || operation_id.trim().is_empty()
            || tenant_id.len() > 128
            || task_id.len() > 256
            || operation_id.len() > 256
        {
            return Err(ComputeRepositoryError::InvalidRuntimeOperation);
        }
        Ok(self
            .repo
            .get_runtime_operation(tenant_id, operation_id)
            .await?
            .filter(|task| task.task_id == task_id))
    }

    /// Authorizes VM Guest execution only for a successful Create target whose
    /// same-tenant Compute instance is still active on the selected node.
    pub async fn authorize_runtime_workload(
        &self,
        tenant_id: &str,
        task_id: &str,
        operation_id: &str,
        target: &RuntimeWorkloadAuthorizationRequest,
    ) -> Result<bool, ComputeRepositoryError> {
        if !valid_runtime_identity(tenant_id)
            || !valid_runtime_identity(task_id)
            || !valid_runtime_identity(operation_id)
            || !target.is_valid()
        {
            return Err(ComputeRepositoryError::InvalidRuntimeOperation);
        }
        if target.deadline_unix_ms <= unix_time_millis() {
            return Ok(false);
        }
        let Some(task) = self
            .get_runtime_operation_for_task(tenant_id, task_id, operation_id)
            .await?
        else {
            return Ok(false);
        };
        let Some(observation) = task.observation.as_ref() else {
            return Ok(false);
        };
        if task.state != RuntimeOperationTaskState::Succeeded
            || task.tenant_id != tenant_id
            || task.task_id != task_id
            || task.operation_id != operation_id
            || task.request.context.tenant_id != tenant_id
            || task.request.context.task_id != task_id
            || task.request.context.operation_id != operation_id
            || task.request.context.subject_id != target.subject_id
            || task.request.context.project_id != target.project_id
            || !matches!(&task.request.operation, RuntimeOperation::Create(_))
            || task.request.instance_id != target.instance_id
            || task.request.node_id != target.node_id
            || task.request.provider_type != target.provider_type
            || task.request.context.fencing_generation != target.fencing_generation
            || observation.provider_instance_id.as_deref()
                != Some(target.provider_instance_id.as_str())
            || observation.fencing_generation != target.fencing_generation
            || !matches!(
                observation.outcome,
                RuntimeOperationOutcome::Applied | RuntimeOperationOutcome::AlreadyApplied
            )
        {
            return Ok(false);
        }
        let Some(instance) = self.get_instance(tenant_id, &target.instance_id).await? else {
            return Ok(false);
        };
        Ok(instance.is_active() && instance.node_id.as_deref() == Some(target.node_id.as_str()))
    }

    pub async fn get_instance(
        &self,
        tenant_id: &str,
        instance_id: &str,
    ) -> Result<Option<ComputeInstance>, ComputeRepositoryError> {
        self.repo.get_instance(tenant_id, instance_id).await
    }

    pub async fn record_allocation(
        &self,
        allocation: ComputeAllocation,
    ) -> Result<(), ComputeRepositoryError> {
        self.repo.upsert_allocation(allocation).await
    }

    pub async fn get_allocation(
        &self,
        tenant_id: &str,
        allocation_id: &str,
    ) -> Result<Option<ComputeAllocation>, ComputeRepositoryError> {
        self.repo.get_allocation(tenant_id, allocation_id).await
    }

    /// Expires live allocations whose lease lapsed before `as_of`.
    /// Tolerates per-row races (skips already-reconciled rows).
    pub async fn reconcile_expired_allocations(
        &self,
        tenant_id: &str,
        as_of: &str,
        limit: usize,
    ) -> Result<usize, ComputeRepositoryError> {
        let expired = self
            .repo
            .list_expired_allocations(tenant_id, as_of, limit)
            .await?;
        let mut reconciled = 0;
        for allocation in expired {
            if self
                .repo
                .compare_and_set_allocation_state(
                    &allocation.tenant_id,
                    &allocation.allocation_id,
                    allocation.version,
                    "expired",
                    as_of,
                )
                .await?
            {
                reconciled += 1;
            }
        }
        Ok(reconciled)
    }
}

fn valid_runtime_identity(value: &str) -> bool {
    !value.trim().is_empty()
        && value.len() <= 256
        && !value.bytes().any(|byte| byte.is_ascii_control())
}

fn unix_time_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_millis()).ok())
        .unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used)]

    use super::*;
    use crate::lifecycle_task::RuntimeOperationTaskState;
    use crate::repository::InMemoryComputeRepository;
    use crate::runtime_provider::{
        RuntimeObservedState, RuntimeOperationObservation, RuntimeOperationOutcome,
        RuntimeProviderError,
    };
    use crate::ComputeResourceQuota;

    fn make_node(tenant: &str, id: &str, status: &str) -> ComputeNode {
        ComputeNode {
            tenant_id: tenant.to_string(),
            node_id: id.to_string(),
            display_name: None,
            node_kind: "docker".to_string(),
            dispatch_endpoint: "unix:///run/docker.sock".to_string(),
            region: None,
            assurance_capabilities: vec!["container".to_string()],
            capacity_vcpu: 8,
            capacity_memory_mb: 16384,
            capacity_disk_mb: 102400,
            max_units: 4,
            status: status.to_string(),
            last_heartbeat_at: None,
            health_state: None,
            metadata: serde_json::json!({}),
            version: 1,
            created_at: "2026-10-04T00:00:00Z".to_string(),
            updated_at: "2026-10-04T00:00:00Z".to_string(),
            deleted_at: None,
        }
    }

    fn make_allocation(tenant: &str, id: &str, expires: &str) -> ComputeAllocation {
        ComputeAllocation {
            tenant_id: tenant.to_string(),
            allocation_id: id.to_string(),
            consumer_domain: "agents".to_string(),
            consumer_ref: "session.test".to_string(),
            instance_id: None,
            node_id: None,
            requested_target: Some("cloud".to_string()),
            effective_target: "cloud".to_string(),
            allocation_state: "active".to_string(),
            lease_owner: Some("worker-1".to_string()),
            lease_expires_at: Some(expires.to_string()),
            fencing_generation: 0,
            is_current: true,
            version: 1,
            created_at: "2026-10-01T00:00:00Z".to_string(),
            updated_at: "2026-10-01T00:00:00Z".to_string(),
        }
    }

    fn make_provision_request(operation_id: &str, tenant_id: &str) -> ComputeProvisionRequest {
        ComputeProvisionRequest {
            tenant_id: tenant_id.to_owned(),
            subject_id: format!("subject-{tenant_id}"),
            project_id: Some("project-1".to_owned()),
            correlation_id: format!("trace-{operation_id}"),
            task_id: format!("task-{operation_id}"),
            operation_id: operation_id.to_owned(),
            idempotency_key: format!("idempotency-{operation_id}"),
            instance_id: format!("instance-{operation_id}"),
            allocation_id: format!("allocation-{operation_id}"),
            consumer_domain: "custom".to_owned(),
            consumer_ref: format!("deployment-{operation_id}"),
            purpose: "custom".to_owned(),
            provider_type: "docker".to_owned(),
            node_id: None,
            node_kind: Some("docker".to_owned()),
            region: None,
            assurance_level: "container".to_owned(),
            requested_target: Some("in_process".to_owned()),
            vcpu: 2,
            memory_mb: 512,
            disk_mb: 1024,
            image: format!("registry.example/app@sha256:{}", "a".repeat(64)),
            command: vec!["serve".to_owned()],
            labels: std::collections::BTreeMap::new(),
            deadline_unix_ms: 1_888_000_000_000,
            lease_expires_at: None,
        }
    }

    #[tokio::test]
    async fn provisioning_selects_capacity_and_enqueues_create_task() {
        let service = ComputeService::new(Arc::new(InMemoryComputeRepository::new()));
        service
            .register_node(make_node("10", "node.1", "active"))
            .await
            .expect("node registration succeeds");

        let request = make_provision_request("operation-provision", "10");
        let provisioned = service
            .provision(request.clone())
            .await
            .expect("provision succeeds");
        assert_eq!(provisioned.instance.state, "provisioning");
        assert_eq!(provisioned.instance.node_id.as_deref(), Some("node.1"));
        assert_eq!(provisioned.allocation.allocation_state, "allocating");
        assert_eq!(
            provisioned.runtime_task.state,
            RuntimeOperationTaskState::Queued
        );
        assert_eq!(
            provisioned.runtime_task.request.instance_id,
            request.instance_id
        );
        assert_eq!(
            provisioned.runtime_task.request.context.task_id,
            request.task_id
        );
        let crate::runtime_provider::RuntimeOperation::Create(spec) =
            &provisioned.runtime_task.request.operation
        else {
            panic!("provisioning must enqueue a Create operation");
        };
        assert!(spec.disk_bytes.is_none());

        let replay = service
            .provision(request)
            .await
            .expect("idempotent replay succeeds");
        assert_eq!(replay, provisioned);
    }

    #[tokio::test]
    async fn provisioning_rejects_capacity_and_cross_tenant_access() {
        let repo = Arc::new(InMemoryComputeRepository::new());
        let service = ComputeService::new(Arc::clone(&repo) as Arc<dyn ComputeRepository>);
        let mut node = make_node("10", "node.1", "active");
        node.max_units = 1;
        service
            .register_node(node)
            .await
            .expect("node registration succeeds");
        service
            .provision(make_provision_request("operation-first", "10"))
            .await
            .expect("first provisioning succeeds");

        assert!(matches!(
            service
                .provision(make_provision_request("operation-second", "10"))
                .await,
            Err(ComputeRepositoryError::NoCapacity)
        ));
        assert!(matches!(
            service
                .provision(make_provision_request("operation-other-tenant", "20"))
                .await,
            Err(ComputeRepositoryError::NoCapacity)
        ));
    }

    #[tokio::test]
    async fn provisioning_enforces_tenant_and_project_resource_quotas() {
        let repo = Arc::new(InMemoryComputeRepository::new());
        let service = ComputeService::new(Arc::clone(&repo) as Arc<dyn ComputeRepository>);
        let mut node = make_node("10", "node.1", "active");
        node.capacity_vcpu = 16;
        node.capacity_memory_mb = 16384;
        node.capacity_disk_mb = 65536;
        node.max_units = 8;
        service
            .register_node(node)
            .await
            .expect("node registration succeeds");
        service
            .configure_resource_quota(ComputeResourceQuota {
                tenant_id: "10".to_owned(),
                project_id: None,
                max_instances: 2,
                max_vcpu: 4,
                max_memory_mb: 1024,
                max_disk_mb: 2048,
            })
            .await
            .expect("tenant quota configures");
        service
            .configure_resource_quota(ComputeResourceQuota {
                tenant_id: "10".to_owned(),
                project_id: Some("project-1".to_owned()),
                max_instances: 1,
                max_vcpu: 2,
                max_memory_mb: 512,
                max_disk_mb: 1024,
            })
            .await
            .expect("project quota configures");

        let first_request = make_provision_request("operation-quota-first", "10");
        let first = service
            .provision(first_request.clone())
            .await
            .expect("first project reservation succeeds");
        assert_eq!(first.instance.project_id.as_deref(), Some("project-1"));
        assert_eq!(first.instance.workspace_ref, None);
        assert_eq!(
            service
                .provision(first_request)
                .await
                .expect("idempotent replay does not consume quota twice"),
            first
        );

        assert!(matches!(
            service
                .provision(make_provision_request("operation-quota-project", "10"))
                .await,
            Err(ComputeRepositoryError::QuotaExceeded)
        ));

        let mut other_project = make_provision_request("operation-quota-other-project", "10");
        other_project.project_id = Some("project-2".to_owned());
        service
            .provision(other_project)
            .await
            .expect("project quota is isolated from another project");

        let mut tenant_exceeded = make_provision_request("operation-quota-tenant", "10");
        tenant_exceeded.project_id = Some("project-3".to_owned());
        assert!(matches!(
            service.provision(tenant_exceeded).await,
            Err(ComputeRepositoryError::QuotaExceeded)
        ));
    }

    #[tokio::test]
    async fn resource_quota_validation_rejects_invalid_scope_and_negative_limits() {
        let service = ComputeService::new(Arc::new(InMemoryComputeRepository::new()));
        let invalid = ComputeResourceQuota {
            tenant_id: "10".to_owned(),
            project_id: Some("  ".to_owned()),
            max_instances: -1,
            max_vcpu: 0,
            max_memory_mb: 0,
            max_disk_mb: 0,
        };
        assert!(matches!(
            service.configure_resource_quota(invalid).await,
            Err(ComputeRepositoryError::InvalidResourceQuota)
        ));
    }

    #[tokio::test]
    async fn provisioning_rejects_duplicate_consumer_within_the_verified_tenant() {
        let repo = Arc::new(InMemoryComputeRepository::new());
        let service = ComputeService::new(Arc::clone(&repo) as Arc<dyn ComputeRepository>);
        service
            .register_node(make_node("20", "tenant-node", "active"))
            .await
            .expect("tenant node registration succeeds");

        let first = make_provision_request("operation-shared-1", "20");
        service
            .provision(first.clone())
            .await
            .expect("tenant placement succeeds");
        let mut duplicate = make_provision_request("operation-shared-2", "20");
        duplicate.consumer_ref = first.consumer_ref;
        assert!(matches!(
            service.provision(duplicate).await,
            Err(ComputeRepositoryError::ProvisioningConflict)
        ));
    }

    #[tokio::test]
    async fn provisioning_does_not_borrow_a_platform_shared_node() {
        let repo = Arc::new(InMemoryComputeRepository::new());
        let service = ComputeService::new(Arc::clone(&repo) as Arc<dyn ComputeRepository>);
        service
            .register_node(make_node("0", "shared-node", "active"))
            .await
            .expect("shared node registration succeeds");

        let error = service
            .provision(make_provision_request("operation-shared-1", "20"))
            .await
            .expect_err("a tenant must not borrow a platform-shared node");
        assert!(matches!(error, ComputeRepositoryError::NoCapacity));
    }

    #[tokio::test]
    async fn runtime_results_update_provisioned_lifecycle_states() {
        let repo = Arc::new(InMemoryComputeRepository::new());
        let service = ComputeService::new(Arc::clone(&repo) as Arc<dyn ComputeRepository>);
        service
            .register_node(make_node("10", "node.1", "active"))
            .await
            .expect("node registration succeeds");

        let success = service
            .provision(make_provision_request("operation-success", "10"))
            .await
            .expect("provision succeeds");
        let success_claim = repo
            .claim_next_runtime_operation("worker-success")
            .await
            .expect("claim succeeds")
            .expect("claim exists");
        repo.complete_runtime_operation(
            &success_claim,
            RuntimeOperationObservation {
                operation_id: success_claim.request.context.operation_id.clone(),
                instance_id: success_claim.request.instance_id.clone(),
                fencing_generation: success_claim.request.context.fencing_generation,
                provider_instance_id: Some("provider-success".to_owned()),
                outcome: RuntimeOperationOutcome::Applied,
                state: RuntimeObservedState::Created,
                observed_at_unix_ms: 1_888_000_000_001,
                endpoints: Vec::new(),
                metrics: serde_json::Value::Null,
            },
        )
        .await
        .expect("complete succeeds");
        assert_eq!(
            service
                .get_instance("10", &success.instance.instance_id)
                .await
                .expect("instance read succeeds")
                .expect("instance exists")
                .state,
            "active"
        );
        assert_eq!(
            service
                .get_allocation("10", &success.allocation.allocation_id)
                .await
                .expect("allocation read succeeds")
                .expect("allocation exists")
                .allocation_state,
            "active"
        );

        let failure = service
            .provision(make_provision_request("operation-failure", "10"))
            .await
            .expect("second provision succeeds");
        let failure_claim = repo
            .claim_next_runtime_operation("worker-failure")
            .await
            .expect("claim succeeds")
            .expect("claim exists");
        repo.fail_runtime_operation(&failure_claim, RuntimeProviderError::Rejected)
            .await
            .expect("failure commit succeeds");
        assert_eq!(
            service
                .get_instance("10", &failure.instance.instance_id)
                .await
                .expect("instance read succeeds")
                .expect("instance exists")
                .state,
            "failed"
        );
        assert_eq!(
            service
                .get_allocation("10", &failure.allocation.allocation_id)
                .await
                .expect("allocation read succeeds")
                .expect("allocation exists")
                .allocation_state,
            "failed"
        );

        let unknown = service
            .provision(make_provision_request("operation-unknown", "10"))
            .await
            .expect("third provision succeeds");
        let unknown_claim = repo
            .claim_next_runtime_operation("worker-unknown")
            .await
            .expect("claim succeeds")
            .expect("claim exists");
        repo.fail_runtime_operation(&unknown_claim, RuntimeProviderError::OutcomeUnknown)
            .await
            .expect("unknown outcome commit succeeds");
        assert_eq!(
            service
                .get_instance("10", &unknown.instance.instance_id)
                .await
                .expect("instance read succeeds")
                .expect("instance exists")
                .state,
            "provisioning"
        );
        assert_eq!(
            service
                .get_allocation("10", &unknown.allocation.allocation_id)
                .await
                .expect("allocation read succeeds")
                .expect("allocation exists")
                .allocation_state,
            "allocating"
        );
    }

    #[tokio::test]
    async fn workload_authorization_requires_current_matching_active_create_target() {
        let repo = Arc::new(InMemoryComputeRepository::new());
        let service = ComputeService::new(Arc::clone(&repo) as Arc<dyn ComputeRepository>);
        service
            .register_node(make_node("10", "node.workload", "active"))
            .await
            .expect("node registration succeeds");
        let provisioned = service
            .provision(make_provision_request("operation-workload", "10"))
            .await
            .expect("provision succeeds");
        let task = &provisioned.runtime_task;
        let target = RuntimeWorkloadAuthorizationRequest {
            subject_id: task.request.context.subject_id.clone(),
            project_id: task.request.context.project_id.clone(),
            instance_id: provisioned.instance.instance_id.clone(),
            node_id: provisioned.instance.node_id.clone().expect("node selected"),
            provider_type: task.request.provider_type.clone(),
            provider_instance_id: "provider-workload".to_owned(),
            fencing_generation: task.request.context.fencing_generation,
            deadline_unix_ms: unix_time_millis().saturating_add(60_000),
        };
        assert!(!service
            .authorize_runtime_workload("10", &task.task_id, &task.operation_id, &target)
            .await
            .expect("authorization check succeeds"));

        let claim = repo
            .claim_next_runtime_operation("worker-workload")
            .await
            .expect("claim succeeds")
            .expect("task is queued");
        repo.complete_runtime_operation(
            &claim,
            RuntimeOperationObservation {
                operation_id: claim.request.context.operation_id.clone(),
                instance_id: claim.request.instance_id.clone(),
                fencing_generation: claim.request.context.fencing_generation,
                provider_instance_id: Some(target.provider_instance_id.clone()),
                outcome: RuntimeOperationOutcome::Applied,
                state: RuntimeObservedState::Created,
                observed_at_unix_ms: unix_time_millis(),
                endpoints: Vec::new(),
                metrics: serde_json::Value::Null,
            },
        )
        .await
        .expect("Create task completes");

        assert!(service
            .authorize_runtime_workload("10", &task.task_id, &task.operation_id, &target)
            .await
            .expect("active target authorization succeeds"));

        let mut mismatched_subject = target.clone();
        mismatched_subject.subject_id = "subject-other".to_owned();
        assert!(!service
            .authorize_runtime_workload(
                "10",
                &task.task_id,
                &task.operation_id,
                &mismatched_subject
            )
            .await
            .expect("mismatched subject is rejected"));

        let mut mismatched_project = target.clone();
        mismatched_project.project_id = Some("project-other".to_owned());
        assert!(!service
            .authorize_runtime_workload(
                "10",
                &task.task_id,
                &task.operation_id,
                &mismatched_project
            )
            .await
            .expect("mismatched project is rejected"));

        let mut mismatched_target = target.clone();
        mismatched_target.node_id = "node.other".to_owned();
        assert!(
            !service
                .authorize_runtime_workload(
                    "10",
                    &task.task_id,
                    &task.operation_id,
                    &mismatched_target,
                )
                .await
                .expect("mismatched target is rejected")
        );

        let mut expired_target = target.clone();
        expired_target.deadline_unix_ms = 1;
        assert!(!service
            .authorize_runtime_workload("10", &task.task_id, &task.operation_id, &expired_target)
            .await
            .expect("expired request is rejected"));

        let mut inactive_instance = service
            .get_instance("10", &target.instance_id)
            .await
            .expect("instance read succeeds")
            .expect("instance exists");
        inactive_instance.state = "stopped".to_owned();
        inactive_instance.version += 1;
        service
            .create_instance(inactive_instance)
            .await
            .expect("instance update succeeds");
        assert!(!service
            .authorize_runtime_workload("10", &task.task_id, &task.operation_id, &target)
            .await
            .expect("inactive instance is rejected"));
    }

    #[tokio::test]
    async fn node_registration_and_eligibility() {
        let service = ComputeService::new(Arc::new(InMemoryComputeRepository::new()));

        service
            .register_node(make_node("10", "node.1", "active"))
            .await
            .expect("node registration succeeds");
        service
            .register_node(make_node("10", "node.2", "draining"))
            .await
            .expect("node registration succeeds");

        let eligible = service
            .list_eligible_nodes("10", Some("docker"))
            .await
            .expect("eligible nodes can be listed");
        assert_eq!(eligible.len(), 1);
        assert_eq!(eligible[0].node_id, "node.1");

        // Tenant isolation: another tenant sees nothing.
        let other = service
            .list_eligible_nodes("20", Some("docker"))
            .await
            .expect("other tenant nodes can be listed");
        assert!(other.is_empty());
    }

    #[tokio::test]
    async fn reconcile_expires_lapsed_allocations() {
        let service = ComputeService::new(Arc::new(InMemoryComputeRepository::new()));

        service
            .record_allocation(make_allocation("10", "alloc.1", "2026-10-03T00:00:00Z"))
            .await
            .expect("allocation insert succeeds");

        let reconciled = service
            .reconcile_expired_allocations("10", "2026-10-04T00:00:00Z", 10)
            .await
            .expect("reconciliation succeeds");
        assert_eq!(reconciled, 1);

        let alloc = service
            .get_allocation("10", "alloc.1")
            .await
            .expect("allocation lookup succeeds")
            .expect("allocation exists");
        assert_eq!(alloc.allocation_state, "expired");

        let reconciled_again = service
            .reconcile_expired_allocations("10", "2026-10-04T00:00:00Z", 10)
            .await
            .expect("repeat reconciliation succeeds");
        assert_eq!(reconciled_again, 0);
    }

    #[tokio::test]
    async fn expired_allocation_compare_and_set_does_not_overwrite_a_renewed_lease() {
        let repo = Arc::new(InMemoryComputeRepository::new());
        let service = ComputeService::new(Arc::clone(&repo) as Arc<dyn ComputeRepository>);
        let mut allocation = make_allocation("10", "alloc.renewed", "2026-10-03T00:00:00Z");
        allocation.version = 4;
        repo.upsert_allocation(allocation.clone())
            .await
            .expect("allocation insert succeeds");

        repo.compare_and_set_allocation_state(
            "10",
            "alloc.renewed",
            4,
            "active",
            "2026-10-03T12:00:00Z",
        )
        .await
        .expect("lease renewal succeeds");
        let mut renewed = repo
            .get_allocation("10", "alloc.renewed")
            .await
            .expect("allocation lookup succeeds")
            .expect("allocation exists");
        renewed.lease_expires_at = Some("2026-10-05T00:00:00Z".to_owned());
        repo.upsert_allocation(renewed)
            .await
            .expect("renewed lease persists");

        let reconciled = service
            .reconcile_expired_allocations("10", "2026-10-04T00:00:00Z", 10)
            .await
            .expect("reconciliation succeeds");
        assert_eq!(reconciled, 0);
        let stored = service
            .get_allocation("10", "alloc.renewed")
            .await
            .expect("allocation lookup succeeds")
            .expect("allocation exists");
        assert_eq!(stored.allocation_state, "active");
        assert_eq!(stored.version, 5);
    }
}
