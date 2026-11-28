#![allow(clippy::expect_used, clippy::unwrap_used)]

use async_trait::async_trait;
use sdkwork_compute_service::{
    RuntimeInstanceSpec, RuntimeObservedState, RuntimeOperation, RuntimeOperationContext,
    RuntimeOperationObservation, RuntimeOperationOutcome, RuntimeOperationProvider,
    RuntimeOperationRequest, RuntimeProviderError,
};

struct ContractProvider;

#[async_trait]
impl RuntimeOperationProvider for ContractProvider {
    async fn execute(
        &self,
        request: &RuntimeOperationRequest,
    ) -> Result<RuntimeOperationObservation, RuntimeProviderError> {
        Ok(RuntimeOperationObservation {
            operation_id: request.context.operation_id.clone(),
            instance_id: request.instance_id.clone(),
            fencing_generation: request.context.fencing_generation,
            provider_instance_id: Some("provider-instance-1".to_owned()),
            outcome: RuntimeOperationOutcome::Applied,
            state: RuntimeObservedState::Created,
            observed_at_unix_ms: 1_888_000_000_000,
            endpoints: Vec::new(),
            metrics: serde_json::json!({}),
        })
    }
}

fn create_request() -> RuntimeOperationRequest {
    RuntimeOperationRequest {
        provider_type: "docker".to_owned(),
        node_id: "node-1".to_owned(),
        context: RuntimeOperationContext {
            tenant_id: "tenant-1".to_owned(),
            subject_id: "subject-1".to_owned(),
            project_id: Some("project-1".to_owned()),
            correlation_id: "trace-1".to_owned(),
            task_id: "task-1".to_owned(),
            operation_id: "operation-1".to_owned(),
            idempotency_key: "stable-retry-token".to_owned(),
            fencing_generation: 8,
            deadline_unix_ms: 1_888_000_000_000,
        },
        instance_id: "compute-instance-1".to_owned(),
        provider_instance_id: None,
        operation: RuntimeOperation::Create(RuntimeInstanceSpec {
            image: "registry.example/worker@sha256:immutable".to_owned(),
            command: vec!["worker".to_owned()],
            cpu_millis: 1000,
            memory_bytes: 64 * 1024 * 1024,
            disk_bytes: Some(20 * 1024 * 1024 * 1024),
            labels: Default::default(),
        }),
    }
}

#[tokio::test]
async fn provider_port_preserves_compute_identity_and_fencing_context() {
    let request = create_request();
    let observation = ContractProvider
        .execute(&request)
        .await
        .expect("provider returns a normalized observation");

    assert_eq!(request.provider_type, "docker");
    assert_eq!(request.node_id, "node-1");
    assert_eq!(request.context.tenant_id, "tenant-1");
    assert_eq!(request.context.subject_id, "subject-1");
    assert_eq!(request.context.idempotency_key, "stable-retry-token");
    assert_eq!(observation.operation_id, request.context.operation_id);
    assert_eq!(observation.instance_id, request.instance_id);
    assert_eq!(observation.fencing_generation, 8);
}

#[test]
fn create_request_serializes_provider_target_and_resource_shape() {
    let serialized = serde_json::to_value(create_request()).expect("request serializes");

    assert_eq!(serialized["providerType"], "docker");
    assert_eq!(serialized["nodeId"], "node-1");
    assert_eq!(serialized["context"]["fencingGeneration"], 8);
    assert_eq!(serialized["operation"]["type"], "create");
    assert_eq!(
        serialized["operation"]["spec"]["diskBytes"],
        20 * 1024 * 1024 * 1024_u64
    );
}

#[test]
fn ambiguous_provider_failure_is_classified_for_reconciliation() {
    let error = RuntimeProviderError::OutcomeUnknown;

    assert_eq!(
        error.to_string(),
        "runtime operation outcome is unknown and requires reconciliation"
    );
    assert_eq!(error, RuntimeProviderError::OutcomeUnknown);
}
