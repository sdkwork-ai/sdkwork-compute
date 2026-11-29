//! Durable Compute runtime-operation worker contract tests.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;

use async_trait::async_trait;
use sdkwork_compute_service::{
    ComputeRepository, ComputeService, InMemoryComputeRepository, RuntimeInstanceSpec,
    RuntimeObservedState, RuntimeOperation, RuntimeOperationContext, RuntimeOperationObservation,
    RuntimeOperationOutcome, RuntimeOperationProvider, RuntimeOperationRequest,
    RuntimeOperationTaskState, RuntimeOperationWorker, RuntimeOperationWorkerResult,
    RuntimeProviderError,
};
use serde_json::Value;

struct FakeProvider {
    result: Result<RuntimeOperationObservation, RuntimeProviderError>,
}

#[async_trait]
impl RuntimeOperationProvider for FakeProvider {
    async fn execute(
        &self,
        _request: &RuntimeOperationRequest,
    ) -> Result<RuntimeOperationObservation, RuntimeProviderError> {
        self.result.clone()
    }
}

fn request(operation_id: &str, deadline_unix_ms: i64) -> RuntimeOperationRequest {
    RuntimeOperationRequest {
        provider_type: "docker".to_owned(),
        node_id: "node-1".to_owned(),
        context: RuntimeOperationContext {
            tenant_id: "tenant-1".to_owned(),
            subject_id: "subject-1".to_owned(),
            project_id: Some("project-1".to_owned()),
            correlation_id: "trace-1".to_owned(),
            task_id: format!("task-{operation_id}"),
            operation_id: operation_id.to_owned(),
            idempotency_key: format!("idempotency-{operation_id}"),
            fencing_generation: 7,
            deadline_unix_ms,
        },
        instance_id: "instance-1".to_owned(),
        provider_instance_id: None,
        operation: RuntimeOperation::Create(RuntimeInstanceSpec {
            image: format!("registry.example/app@sha256:{}", "a".repeat(64)),
            command: vec!["serve".to_owned()],
            cpu_millis: 1000,
            memory_bytes: 128 * 1024 * 1024,
            disk_bytes: None,
            labels: Default::default(),
        }),
    }
}

fn observation(operation_id: &str) -> RuntimeOperationObservation {
    RuntimeOperationObservation {
        operation_id: operation_id.to_owned(),
        instance_id: "instance-1".to_owned(),
        fencing_generation: 7,
        provider_instance_id: Some("container-id".to_owned()),
        outcome: RuntimeOperationOutcome::Applied,
        state: RuntimeObservedState::Created,
        observed_at_unix_ms: unix_time_millis(),
        endpoints: Vec::new(),
        metrics: Value::Null,
    }
}

fn unix_time_millis() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock follows unix epoch")
            .as_millis(),
    )
    .expect("unix time fits i64 milliseconds")
}

fn provider(
    result: Result<RuntimeOperationObservation, RuntimeProviderError>,
) -> (String, Arc<dyn RuntimeOperationProvider>) {
    ("docker".to_owned(), Arc::new(FakeProvider { result }))
}

#[tokio::test]
async fn worker_persists_correlated_observation_and_replays_idempotently() {
    let repository = Arc::new(InMemoryComputeRepository::new());
    let service = ComputeService::new(Arc::clone(&repository) as Arc<dyn ComputeRepository>);
    let request = request("operation-success", unix_time_millis() + 60_000);
    let queued = service
        .enqueue_runtime_operation(request.clone())
        .await
        .expect("authorized operation is queued");
    let replay = service
        .enqueue_runtime_operation(request)
        .await
        .expect("same operation replays");
    assert_eq!(queued, replay);
    assert_eq!(queued.state, RuntimeOperationTaskState::Queued);

    let worker = RuntimeOperationWorker::new(
        "worker-1",
        Arc::clone(&repository) as Arc<dyn ComputeRepository>,
        [provider(Ok(observation("operation-success")))],
    )
    .expect("worker composition is valid");
    assert_eq!(
        worker.run_once().await.expect("worker completes task"),
        RuntimeOperationWorkerResult::Succeeded
    );
    let stored = service
        .get_runtime_operation("tenant-1", "operation-success")
        .await
        .expect("task lookup succeeds")
        .expect("task exists");
    assert_eq!(stored.state, RuntimeOperationTaskState::Succeeded);
    assert_eq!(stored.attempts, 1);
    let stored_observation = stored
        .observation
        .expect("provider observation is committed");
    assert_eq!(stored_observation.operation_id, "operation-success");
    assert_eq!(stored_observation.instance_id, "instance-1");
    assert_eq!(stored_observation.fencing_generation, 7);
    assert_eq!(
        worker.run_once().await.expect("worker is idle"),
        RuntimeOperationWorkerResult::Idle
    );
}

#[tokio::test]
async fn unknown_provider_outcome_is_persisted_without_automatic_retry() {
    let repository = Arc::new(InMemoryComputeRepository::new());
    let service = ComputeService::new(Arc::clone(&repository) as Arc<dyn ComputeRepository>);
    service
        .enqueue_runtime_operation(request("operation-unknown", unix_time_millis() + 60_000))
        .await
        .expect("authorized operation is queued");
    let worker = RuntimeOperationWorker::new(
        "worker-1",
        Arc::clone(&repository) as Arc<dyn ComputeRepository>,
        [provider(Err(RuntimeProviderError::OutcomeUnknown))],
    )
    .expect("worker composition is valid");

    assert_eq!(
        worker
            .run_once()
            .await
            .expect("worker records unknown outcome"),
        RuntimeOperationWorkerResult::OutcomeUnknown
    );
    let stored = service
        .get_runtime_operation("tenant-1", "operation-unknown")
        .await
        .expect("task lookup succeeds")
        .expect("task exists");
    assert_eq!(stored.state, RuntimeOperationTaskState::OutcomeUnknown);
    assert_eq!(stored.failure, Some(RuntimeProviderError::OutcomeUnknown));
    assert_eq!(
        worker
            .run_once()
            .await
            .expect("worker does not retry uncertain operation"),
        RuntimeOperationWorkerResult::Idle
    );
}

#[tokio::test]
async fn expired_worker_lease_rejects_stale_commit_and_is_not_reclaimed() {
    let repository = Arc::new(InMemoryComputeRepository::new());
    let request = request("operation-expired", unix_time_millis() + 30);
    repository
        .enqueue_runtime_operation(request)
        .await
        .expect("task enqueue succeeds");
    let claim = repository
        .claim_next_runtime_operation("worker-1")
        .await
        .expect("claim query succeeds")
        .expect("task is claimed");

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    assert!(!repository
        .complete_runtime_operation(&claim, observation("operation-expired"))
        .await
        .expect("stale commit check succeeds"));
    assert!(repository
        .claim_next_runtime_operation("worker-2")
        .await
        .expect("expired lease reconciliation succeeds")
        .is_none());
    let stored = repository
        .get_runtime_operation("tenant-1", "operation-expired")
        .await
        .expect("task lookup succeeds")
        .expect("task exists");
    assert_eq!(stored.state, RuntimeOperationTaskState::OutcomeUnknown);
    assert_eq!(stored.lease_generation, claim.lease_generation + 1);
}

#[tokio::test]
async fn duplicate_idempotency_with_changed_request_is_rejected() {
    let repository = Arc::new(InMemoryComputeRepository::new());
    let service = ComputeService::new(Arc::clone(&repository) as Arc<dyn ComputeRepository>);
    let original = request("operation-conflict", unix_time_millis() + 60_000);
    service
        .enqueue_runtime_operation(original.clone())
        .await
        .expect("original operation is queued");
    let mut changed = original;
    changed.instance_id = "instance-other".to_owned();
    changed.context.operation_id = "operation-other".to_owned();

    assert!(matches!(
        service.enqueue_runtime_operation(changed).await,
        Err(sdkwork_compute_service::ComputeRepositoryError::IdempotencyConflict)
    ));
}

#[tokio::test]
async fn competing_workers_can_claim_only_one_copy_of_a_task() {
    let repository = Arc::new(InMemoryComputeRepository::new());
    let queued = request("operation-single-claim", unix_time_millis() + 60_000);
    repository
        .enqueue_runtime_operation(queued.clone())
        .await
        .expect("task enqueue succeeds");

    let first_repository = Arc::clone(&repository);
    let second_repository = Arc::clone(&repository);
    let (first, second) = tokio::join!(
        first_repository.claim_next_runtime_operation("worker-1"),
        second_repository.claim_next_runtime_operation("worker-2"),
    );
    let claims = [
        first.expect("first claim succeeds"),
        second.expect("second claim succeeds"),
    ];
    assert_eq!(claims.iter().filter(|claim| claim.is_some()).count(), 1);
    let claim = claims
        .into_iter()
        .flatten()
        .next()
        .expect("one claim succeeds");
    assert_eq!(
        claim.lease_expires_at_unix_ms,
        queued.context.deadline_unix_ms
    );
}
