//! Compute service: high-level operations over the compute domain.

use std::sync::Arc;

use crate::error::ComputeRepositoryError;
use crate::model::{ComputeAllocation, ComputeInstance, ComputeNode};
use crate::repository::ComputeRepository;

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

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used)]

    use super::*;
    use crate::repository::InMemoryComputeRepository;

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
