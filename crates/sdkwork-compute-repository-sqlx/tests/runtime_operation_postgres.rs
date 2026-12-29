//! PostgreSQL concurrency and fencing evidence for runtime operation tasks.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;

use sdkwork_compute_repository_sqlx::port::PgComputeRepository;
use sdkwork_compute_service::{
    ComputeProvisionRequest, ComputeRepository, ComputeResourceQuota, ComputeService,
    RuntimeInstanceSpec, RuntimeObservedState, RuntimeOperation, RuntimeOperationContext,
    RuntimeOperationObservation, RuntimeOperationOutcome, RuntimeOperationRequest,
    RuntimeOperationTaskState,
};
use sdkwork_database_id::SnowflakeIdGenerator;
use sqlx::{postgres::PgPoolOptions, PgPool};

fn unix_time_millis() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock follows unix epoch")
            .as_millis(),
    )
    .expect("unix timestamp fits i64 milliseconds")
}

fn unique_schema_suffix() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock follows unix epoch")
        .as_nanos()
}

fn request(operation_id: &str, idempotency_key: &str) -> RuntimeOperationRequest {
    RuntimeOperationRequest {
        provider_type: "docker".to_owned(),
        node_id: "node-1".to_owned(),
        context: RuntimeOperationContext {
            tenant_id: "tenant-1".to_owned(),
            subject_id: "subject-1".to_owned(),
            project_id: None,
            correlation_id: "trace-1".to_owned(),
            task_id: format!("task-{operation_id}"),
            operation_id: operation_id.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            fencing_generation: 3,
            deadline_unix_ms: unix_time_millis() + 60_000,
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

fn observation(request: &RuntimeOperationRequest) -> RuntimeOperationObservation {
    RuntimeOperationObservation {
        operation_id: request.context.operation_id.clone(),
        instance_id: request.instance_id.clone(),
        fencing_generation: request.context.fencing_generation,
        provider_instance_id: Some("provider-instance-1".to_owned()),
        outcome: RuntimeOperationOutcome::Applied,
        state: RuntimeObservedState::Created,
        observed_at_unix_ms: unix_time_millis(),
        endpoints: Vec::new(),
        metrics: serde_json::Value::Null,
    }
}

async fn test_pool(database_url: &str) -> (PgPool, String) {
    let schema = format!(
        "compute_runtime_test_{}_{}",
        std::process::id(),
        unique_schema_suffix()
    );
    let admin = PgPool::connect(database_url)
        .await
        .expect("connect PostgreSQL admin pool");
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await
        .expect("create isolated test schema");
    let isolated_schema = schema.clone();
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .after_connect(move |connection, _metadata| {
            let schema = isolated_schema.clone();
            Box::pin(async move {
                sqlx::query(&format!("SET search_path TO {schema}, public"))
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect(database_url)
        .await
        .expect("connect isolated PostgreSQL pool");
    sqlx::raw_sql(include_str!(
        "../../../database/ddl/baseline/postgres/0001_compute_baseline.sql"
    ))
    .execute(&pool)
    .await
    .expect("apply Compute baseline in isolated schema");
    sqlx::query("INSERT INTO compute_instance (tenant_id, compute_instance_id, owned_by, purpose, vcpu, memory_mb, disk_mb, assurance_level, state, workspace_ref) VALUES ('tenant-1', 'instance-1', 'subject-1', 'custom', 1, 256, 1024, 'container', 'failed', 'project-legacy')")
        .execute(&pool)
        .await
        .expect("insert task instance foreign-key target");
    sqlx::raw_sql(include_str!(
        "../../../database/migrations/postgres/20261129_add_compute_resource_quotas.up.sql"
    ))
    .execute(&pool)
    .await
    .expect("apply Compute quota migration");
    (pool, schema)
}

async fn remove_schema(database_url: &str, pool: PgPool, schema: &str) {
    pool.close().await;
    let admin = PgPool::connect(database_url)
        .await
        .expect("connect PostgreSQL admin pool");
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&admin)
        .await
        .expect("drop exact isolated test schema");
    admin.close().await;
}

#[tokio::test]
#[ignore = "requires SDKWORK_COMPUTE_TEST_DATABASE_URL pointing to an isolated PostgreSQL test database"]
async fn postgres_runtime_task_idempotency_concurrency_and_fencing() {
    let database_url = std::env::var("SDKWORK_COMPUTE_TEST_DATABASE_URL")
        .expect("set isolated PostgreSQL test URL to run this test");
    let (pool, schema) = test_pool(&database_url).await;
    let repository = Arc::new(PgComputeRepository::with_id_generator(
        Arc::new(pool.clone()),
        Arc::new(SnowflakeIdGenerator::new(1).expect("valid Snowflake node id")),
    ));

    let operation = request("operation-1", "idempotency-1");
    let original = repository
        .enqueue_runtime_operation(operation.clone())
        .await
        .expect("enqueue operation");
    let replay = repository
        .enqueue_runtime_operation(operation.clone())
        .await
        .expect("replay same idempotent request");
    assert_eq!(original, replay);

    let concurrent_request = request("operation-2", "idempotency-2");
    repository
        .enqueue_runtime_operation(concurrent_request)
        .await
        .expect("enqueue concurrent operation");
    let first_repository = Arc::clone(&repository);
    let second_repository = Arc::clone(&repository);
    let (first, second) = tokio::join!(
        first_repository.claim_next_runtime_operation("worker-1"),
        second_repository.claim_next_runtime_operation("worker-2"),
    );
    let first = first.expect("first claim query");
    let second = second.expect("second claim query");
    assert!(first.is_some());
    assert!(second.is_some());
    let first = first.expect("first claim exists");
    let stale_second = second.expect("second task claimed");
    assert_ne!(first.operation_id, stale_second.operation_id);
    assert_eq!(
        first.lease_expires_at_unix_ms,
        first.request.context.deadline_unix_ms
    );
    assert_eq!(
        stale_second.lease_expires_at_unix_ms,
        stale_second.request.context.deadline_unix_ms
    );

    assert!(repository
        .complete_runtime_operation(&first, observation(&first.request))
        .await
        .expect("complete first operation with lease CAS"));
    assert_eq!(
        repository
            .get_runtime_operation("tenant-1", &first.operation_id)
            .await
            .expect("read first operation")
            .expect("first operation exists")
            .state,
        RuntimeOperationTaskState::Succeeded
    );

    let expired_request = request("operation-expired", "idempotency-expired");
    repository
        .enqueue_runtime_operation(expired_request.clone())
        .await
        .expect("enqueue operation for expired lease check");
    let expired_claim = repository
        .claim_next_runtime_operation("worker-expired")
        .await
        .expect("claim expired-check task")
        .expect("expired-check claim exists");
    sqlx::query("UPDATE compute_runtime_operation_task SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE tenant_id = $1 AND operation_id = $2")
        .bind(&expired_claim.tenant_id)
        .bind(&expired_claim.operation_id)
        .execute(&pool)
        .await
        .expect("expire the specific task lease");
    assert!(!repository
        .complete_runtime_operation(&expired_claim, observation(&expired_claim.request))
        .await
        .expect("stale completion is evaluated"));
    assert!(repository
        .claim_next_runtime_operation("worker-reconciler")
        .await
        .expect("claim loop reconciles expired task")
        .is_none());
    assert_eq!(
        repository
            .get_runtime_operation("tenant-1", "operation-expired")
            .await
            .expect("read expired operation")
            .expect("expired task exists")
            .state,
        RuntimeOperationTaskState::OutcomeUnknown
    );

    remove_schema(&database_url, pool, &schema).await;
}

#[tokio::test]
#[ignore = "requires SDKWORK_COMPUTE_TEST_DATABASE_URL pointing to an isolated PostgreSQL test database"]
async fn postgres_provisioning_reserves_capacity_without_oversell() {
    let database_url = std::env::var("SDKWORK_COMPUTE_TEST_DATABASE_URL")
        .expect("set isolated PostgreSQL test URL to run this test");
    let (pool, schema) = test_pool(&database_url).await;
    sqlx::query("INSERT INTO compute_node (tenant_id, compute_node_id, node_kind, dispatch_endpoint, assurance_capabilities, capacity_vcpu, capacity_memory_mb, capacity_disk_mb, max_units, status) VALUES ('tenant-1', 'node-provision', 'docker', 'unix:///run/docker.sock', '[\"container\"]', 2, 512, 1024, 1, 'active')")
        .execute(&pool)
        .await
        .expect("insert provisioning node");
    let repository = Arc::new(PgComputeRepository::with_id_generator(
        Arc::new(pool.clone()),
        Arc::new(SnowflakeIdGenerator::new(2).expect("valid Snowflake node id")),
    ));
    let service_repo: Arc<dyn ComputeRepository> = repository.clone();
    let service = Arc::new(ComputeService::new(service_repo));
    let first = service.provision(provision_request("provision-1")).await;
    let second = service.provision(provision_request("provision-2")).await;
    assert!(first.is_ok(), "first provisioning failed: {first:?}");
    assert!(matches!(
        second,
        Err(sdkwork_compute_service::ComputeRepositoryError::NoCapacity)
    ));
    let stored = service
        .get_runtime_operation("tenant-1", "provision-1")
        .await
        .expect("read provisioning task")
        .expect("provisioning task exists");
    assert_eq!(stored.request.context.task_id, "task-provision-1");
    let claim = repository
        .claim_next_runtime_operation("worker-provision")
        .await
        .expect("claim provisioning task")
        .expect("provisioning claim exists");
    assert!(repository
        .complete_runtime_operation(&claim, observation(&claim.request))
        .await
        .expect("complete provisioning task"));
    assert_eq!(
        service
            .get_instance("tenant-1", "instance-provision-1")
            .await
            .expect("read provisioned instance")
            .expect("provisioned instance exists")
            .state,
        "active"
    );
    assert_eq!(
        service
            .get_allocation("tenant-1", "allocation-provision-1")
            .await
            .expect("read provisioned allocation")
            .expect("provisioned allocation exists")
            .allocation_state,
        "active"
    );
    remove_schema(&database_url, pool, &schema).await;
}

#[tokio::test]
#[ignore = "requires SDKWORK_COMPUTE_TEST_DATABASE_URL pointing to an isolated PostgreSQL test database"]
async fn postgres_quota_enforcement_serializes_project_and_tenant_reservations() {
    let database_url = std::env::var("SDKWORK_COMPUTE_TEST_DATABASE_URL")
        .expect("set isolated PostgreSQL test URL to run this test");
    let (pool, schema) = test_pool(&database_url).await;
    let backfilled_project: Option<String> = sqlx::query_scalar(
        "SELECT project_id FROM compute_instance WHERE tenant_id = 'tenant-1' AND compute_instance_id = 'instance-1'",
    )
    .fetch_one(&pool)
    .await
    .expect("read migrated project identity");
    assert_eq!(backfilled_project.as_deref(), Some("project-legacy"));
    sqlx::query("INSERT INTO compute_node (tenant_id, compute_node_id, node_kind, dispatch_endpoint, assurance_capabilities, capacity_vcpu, capacity_memory_mb, capacity_disk_mb, max_units, status) VALUES ('tenant-1', 'node-quota', 'docker', 'unix:///run/docker.sock', '[\"container\"]', 16, 8192, 8192, 8, 'active')")
        .execute(&pool)
        .await
        .expect("insert quota test node");
    let repository = Arc::new(PgComputeRepository::with_id_generator(
        Arc::new(pool.clone()),
        Arc::new(SnowflakeIdGenerator::new(3).expect("valid Snowflake node id")),
    ));
    let service = Arc::new(ComputeService::new(repository.clone()));
    service
        .configure_resource_quota(ComputeResourceQuota {
            tenant_id: "tenant-1".to_owned(),
            project_id: Some("project-1".to_owned()),
            max_instances: 1,
            max_vcpu: 2,
            max_memory_mb: 256,
            max_disk_mb: 1024,
            max_gpu_count: 0,
        })
        .await
        .expect("configure project quota");

    let mut first_request = provision_request("quota-race-1");
    first_request.node_id = Some("node-quota".to_owned());
    let mut second_request = provision_request("quota-race-2");
    second_request.node_id = Some("node-quota".to_owned());
    let (first_result, second_result) = tokio::join!(
        service.provision(first_request.clone()),
        service.provision(second_request.clone()),
    );
    assert_ne!(first_result.is_ok(), second_result.is_ok());
    let successful_request = if first_result.is_ok() {
        first_request
    } else {
        second_request
    };
    let rejected_result = if first_result.is_err() {
        first_result
    } else {
        second_result
    };
    assert!(matches!(
        rejected_result,
        Err(sdkwork_compute_service::ComputeRepositoryError::QuotaExceeded)
    ));
    service
        .provision(successful_request.clone())
        .await
        .expect("idempotent replay at quota does not reserve twice");

    let mut another_project = provision_request("quota-other-project");
    another_project.project_id = Some("project-2".to_owned());
    another_project.node_id = Some("node-quota".to_owned());
    service
        .provision(another_project)
        .await
        .expect("project-scoped limit does not affect another project");
    service
        .configure_resource_quota(ComputeResourceQuota {
            tenant_id: "tenant-1".to_owned(),
            project_id: None,
            max_instances: 2,
            max_vcpu: 4,
            max_memory_mb: 512,
            max_disk_mb: 2048,
            max_gpu_count: 0,
        })
        .await
        .expect("configure tenant quota");

    let mut tenant_exceeded = provision_request("quota-tenant-exceeded");
    tenant_exceeded.project_id = Some("project-3".to_owned());
    tenant_exceeded.node_id = Some("node-quota".to_owned());
    assert!(matches!(
        service.provision(tenant_exceeded).await,
        Err(sdkwork_compute_service::ComputeRepositoryError::QuotaExceeded)
    ));
    remove_schema(&database_url, pool, &schema).await;
}

fn provision_request(operation_id: &str) -> ComputeProvisionRequest {
    ComputeProvisionRequest {
        tenant_id: "tenant-1".to_owned(),
        subject_id: "subject-1".to_owned(),
        project_id: Some("project-1".to_owned()),
        correlation_id: format!("trace-{operation_id}"),
        task_id: format!("task-{operation_id}"),
        operation_id: operation_id.to_owned(),
        idempotency_key: format!("idempotency-{operation_id}"),
        instance_id: format!("instance-{operation_id}"),
        allocation_id: format!("allocation-{operation_id}"),
        consumer_domain: "custom".to_owned(),
        consumer_ref: operation_id.to_owned(),
        purpose: "custom".to_owned(),
        provider_type: "docker".to_owned(),
        node_id: Some("node-provision".to_owned()),
        node_kind: Some("docker".to_owned()),
        region: None,
        assurance_level: "container".to_owned(),
        requested_target: Some("in_process".to_owned()),
        vcpu: 2,
        memory_mb: 256,
        disk_mb: 1024,
        image: format!("registry.example/app@sha256:{}", "a".repeat(64)),
        offering_id: None,
        image_id: None,
        availability_zone: None,
        architecture: "x86_64".to_owned(),
        gpu_count: 0,
        gpu_type: None,
        tags: serde_json::json!({}),
        command: vec!["serve".to_owned()],
        labels: Default::default(),
        deadline_unix_ms: unix_time_millis() + 60_000,
        lease_expires_at: None,
    }
}
