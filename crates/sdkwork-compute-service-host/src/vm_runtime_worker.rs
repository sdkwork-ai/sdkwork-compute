//! Authenticated HTTP adapter and process configuration for the Compute VM worker.

use async_trait::async_trait;
use reqwest::{redirect::Policy, Client, StatusCode, Url};
use sdkwork_compute_service::{
    RuntimeOperationKind, RuntimeOperationObservation, RuntimeOperationProvider,
    RuntimeOperationRequest, RuntimeProviderError,
};
use sdkwork_iam_web_adapter::IamWebRequestContextResolver;
use sdkwork_web_core::{WebAuthLevel, WebRequestContextResolver, WebSubjectType};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::time::Duration;
use tokio::time::{sleep, Instant};

const VM_RUNTIME_OPERATION_PATH: &str = "/internal/v3/api/vm/runtime/operations:execute";
const VM_SERVICE_URL_ENV: &str = "SDKWORK_COMPUTE_VM_SERVICE_URL";
const VM_CREDENTIALS_FILE_ENV: &str = "SDKWORK_COMPUTE_VM_TENANT_CREDENTIALS_FILE";
const VM_SERVICE_RETRIES: usize = 3;
const VM_RETRY_BACKOFF: [Duration; 2] = [Duration::from_millis(50), Duration::from_millis(100)];
const MAX_CREDENTIALS_FILE_BYTES: u64 = 1024 * 1024;

/// Tenant-bound IAM credentials used by Compute to call VM.
///
/// The ingress API key and service-account access token are read from a
/// separately mounted credentials file and are never included in diagnostics.
#[derive(Clone)]
pub struct TenantVmCredentials {
    ingress_token: String,
    service_access_token: String,
}

impl TenantVmCredentials {
    /// Constructs validated credentials for one IAM tenant.
    pub fn new(ingress_token: String, service_access_token: String) -> Result<Self, String> {
        let ingress_token = normalize_secret(ingress_token, "ingress token")?;
        let service_access_token = normalize_secret(service_access_token, "service access token")?;
        Ok(Self {
            ingress_token,
            service_access_token,
        })
    }
}

/// Remote VM runtime provider used by the Compute-owned durable task worker.
pub struct VmHttpRuntimeOperationProvider {
    client: Client,
    endpoint: Url,
    tenant_credentials: BTreeMap<String, TenantVmCredentials>,
}

impl VmHttpRuntimeOperationProvider {
    /// Loads the VM endpoint and tenant credentials from the process environment.
    ///
    /// # Errors
    ///
    /// Returns a sanitized configuration error without exposing credentials.
    pub fn from_env() -> Result<Self, String> {
        let service_url = std::env::var(VM_SERVICE_URL_ENV)
            .map_err(|_| format!("{VM_SERVICE_URL_ENV} is required"))?;
        let credentials_file = std::env::var(VM_CREDENTIALS_FILE_ENV)
            .map_err(|_| format!("{VM_CREDENTIALS_FILE_ENV} is required"))?;
        Self::from_config(&service_url, Path::new(&credentials_file))
    }

    /// Loads credentials from a mounted JSON file and fixes the VM endpoint.
    pub fn from_config(service_url: &str, credentials_file: &Path) -> Result<Self, String> {
        let endpoint = runtime_endpoint(service_url)?;
        let credentials = read_tenant_credentials(credentials_file)?;
        Self::new(endpoint, credentials)
    }

    /// Verifies every configured credential pair against IAM before tasks are claimed.
    pub async fn validate_iam_credentials(
        &self,
        resolver: &IamWebRequestContextResolver,
    ) -> Result<(), String> {
        for (tenant_id, credentials) in &self.tenant_credentials {
            let ingress = resolver
                .resolve_api_key(&credentials.ingress_token)
                .await
                .map_err(|_| {
                    "VM ingress credential could not be authenticated by IAM".to_owned()
                })?;
            let service = resolver
                .resolve_access_token(&credentials.service_access_token)
                .await
                .map_err(|_| {
                    "VM service access token could not be authenticated by IAM".to_owned()
                })?;
            validate_iam_credential_principals(tenant_id, &ingress, &service)?;
        }
        Ok(())
    }

    /// Constructs a client from validated runtime settings.
    pub fn new(
        endpoint: Url,
        tenant_credentials: BTreeMap<String, TenantVmCredentials>,
    ) -> Result<Self, String> {
        validate_runtime_endpoint(&endpoint)?;
        if tenant_credentials.is_empty()
            || tenant_credentials
                .keys()
                .any(|tenant_id| !valid_tenant_id(tenant_id))
        {
            return Err("VM tenant credentials must contain valid tenant entries".to_owned());
        }
        let client = Client::builder()
            .redirect(Policy::none())
            .build()
            .map_err(|_| "VM HTTP client could not be initialized".to_owned())?;
        Ok(Self {
            client,
            endpoint,
            tenant_credentials,
        })
    }

    async fn execute_attempt(
        &self,
        request: &RuntimeOperationRequest,
        credentials: &TenantVmCredentials,
        remaining: Duration,
    ) -> Result<reqwest::Response, reqwest::Error> {
        self.client
            .post(self.endpoint.clone())
            .header("x-sdkwork-ingress-token", &credentials.ingress_token)
            .header("access-token", &credentials.service_access_token)
            .timeout(remaining)
            .json(request)
            .send()
            .await
    }
}

#[async_trait]
impl RuntimeOperationProvider for VmHttpRuntimeOperationProvider {
    async fn execute(
        &self,
        request: &RuntimeOperationRequest,
    ) -> Result<RuntimeOperationObservation, RuntimeProviderError> {
        let credentials = self
            .tenant_credentials
            .get(&request.context.tenant_id)
            .ok_or(RuntimeProviderError::Rejected)?;
        for attempt in 0..VM_SERVICE_RETRIES {
            let remaining = remaining_operation_time(request)?;
            let started = Instant::now();
            match self.execute_attempt(request, credentials, remaining).await {
                Ok(response) => {
                    let status = response.status();
                    if status.is_success() {
                        let body = response
                            .json::<VmSuccessResponse>()
                            .await
                            .map_err(|_| RuntimeProviderError::OutcomeUnknown)?;
                        if body.code != 0 {
                            return Err(RuntimeProviderError::OutcomeUnknown);
                        }
                        tracing::info!(
                            operation_id = %request.context.operation_id,
                            trace_id = %body.trace_id,
                            provider_type = %request.provider_type,
                            status = status.as_u16(),
                            attempt = attempt + 1,
                            duration_ms = started.elapsed().as_millis() as u64,
                            outcome = "succeeded",
                            "Compute VM runtime request completed"
                        );
                        return Ok(body.data);
                    }
                    let problem = response.json::<VmProblemDetail>().await.ok();
                    let failure =
                        map_vm_problem(status, problem.as_ref(), request.operation.kind());
                    tracing::warn!(
                        operation_id = %request.context.operation_id,
                        trace_id = %request.context.correlation_id,
                        provider_type = %request.provider_type,
                        status = status.as_u16(),
                        attempt = attempt + 1,
                        duration_ms = started.elapsed().as_millis() as u64,
                        failure = ?failure,
                        "Compute VM runtime request returned a failure"
                    );
                    let retryable = matches!(failure, RuntimeProviderError::Unavailable);
                    if retryable && attempt + 1 < VM_SERVICE_RETRIES {
                        wait_before_retry(request, attempt).await?;
                        continue;
                    }
                    return Err(failure);
                }
                Err(error) if error.is_connect() && attempt + 1 < VM_SERVICE_RETRIES => {
                    tracing::warn!(
                        operation_id = %request.context.operation_id,
                        trace_id = %request.context.correlation_id,
                        provider_type = %request.provider_type,
                        attempt = attempt + 1,
                        duration_ms = started.elapsed().as_millis() as u64,
                        "Compute could not connect to the VM runtime service"
                    );
                    wait_before_retry(request, attempt).await?;
                }
                Err(error) if error.is_connect() => {
                    tracing::warn!(
                        operation_id = %request.context.operation_id,
                        trace_id = %request.context.correlation_id,
                        provider_type = %request.provider_type,
                        attempt = attempt + 1,
                        duration_ms = started.elapsed().as_millis() as u64,
                        "Compute could not connect to the VM runtime service"
                    );
                    return Err(RuntimeProviderError::Unavailable);
                }
                Err(_) => {
                    tracing::warn!(
                        operation_id = %request.context.operation_id,
                        trace_id = %request.context.correlation_id,
                        provider_type = %request.provider_type,
                        attempt = attempt + 1,
                        duration_ms = started.elapsed().as_millis() as u64,
                        outcome = "unknown",
                        "Compute VM runtime request timed out or lost its response"
                    );
                    return Err(RuntimeProviderError::OutcomeUnknown);
                }
            }
        }
        Err(RuntimeProviderError::Unavailable)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct VmSuccessResponse {
    code: i32,
    data: RuntimeOperationObservation,
    trace_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct VmProblemDetail {
    code: Option<i32>,
}

fn map_vm_problem(
    status: StatusCode,
    problem: Option<&VmProblemDetail>,
    operation: RuntimeOperationKind,
) -> RuntimeProviderError {
    match (status.as_u16(), problem.and_then(|detail| detail.code)) {
        (408, Some(40801)) => RuntimeProviderError::DeadlineExceededBeforeExecution,
        (404, Some(40402)) => RuntimeProviderError::NotFound,
        (409, Some(40901)) => RuntimeProviderError::Conflict,
        (409, Some(40902)) => RuntimeProviderError::OutcomeUnknown,
        (422, Some(42201)) => RuntimeProviderError::Unsupported { operation },
        (422, Some(42202)) => RuntimeProviderError::Rejected,
        (503, Some(50301 | 50302)) => RuntimeProviderError::Unavailable,
        (401 | 403, _) => RuntimeProviderError::Rejected,
        (429, _) => RuntimeProviderError::Unavailable,
        (400 | 404 | 408 | 409 | 422, _) => RuntimeProviderError::Rejected,
        _ if status.is_server_error() => RuntimeProviderError::OutcomeUnknown,
        _ => RuntimeProviderError::Rejected,
    }
}

fn validate_iam_credential_principals(
    tenant_id: &str,
    ingress: &sdkwork_web_core::WebRequestPrincipal,
    service: &sdkwork_web_core::WebRequestPrincipal,
) -> Result<(), String> {
    if ingress.auth_level() != WebAuthLevel::ApiKey
        || service.subject.subject_type != WebSubjectType::Service
        || ingress.tenant_id() != tenant_id
        || service.tenant_id() != tenant_id
    {
        return Err(
            "VM credentials must be an IAM ingress key and service token for the same tenant"
                .to_owned(),
        );
    }
    Ok(())
}

async fn wait_before_retry(
    request: &RuntimeOperationRequest,
    attempt: usize,
) -> Result<(), RuntimeProviderError> {
    let backoff = VM_RETRY_BACKOFF
        .get(attempt)
        .copied()
        .unwrap_or(Duration::from_millis(100));
    let remaining = remaining_operation_time(request)?;
    if remaining <= backoff {
        return Err(RuntimeProviderError::DeadlineExceededBeforeExecution);
    }
    sleep(backoff).await;
    Ok(())
}

fn remaining_operation_time(
    request: &RuntimeOperationRequest,
) -> Result<Duration, RuntimeProviderError> {
    let now = unix_time_millis().ok_or(RuntimeProviderError::Rejected)?;
    let remaining_ms = request
        .context
        .deadline_unix_ms
        .checked_sub(now)
        .filter(|remaining| *remaining > 0)
        .ok_or(RuntimeProviderError::DeadlineExceededBeforeExecution)?;
    Ok(Duration::from_millis(
        u64::try_from(remaining_ms).map_err(|_| RuntimeProviderError::Rejected)?,
    ))
}

fn runtime_endpoint(service_url: &str) -> Result<Url, String> {
    let mut endpoint = Url::parse(service_url.trim())
        .map_err(|_| format!("{VM_SERVICE_URL_ENV} must be a valid HTTP(S) URL"))?;
    if !matches!(endpoint.scheme(), "http" | "https")
        || endpoint.host_str().is_none()
        || !matches!(endpoint.path(), "" | "/")
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
    {
        return Err(format!(
            "{VM_SERVICE_URL_ENV} must contain an HTTP(S) origin without credentials or path"
        ));
    }
    endpoint.set_path(VM_RUNTIME_OPERATION_PATH);
    validate_runtime_endpoint(&endpoint)?;
    Ok(endpoint)
}

fn validate_runtime_endpoint(endpoint: &Url) -> Result<(), String> {
    if !matches!(endpoint.scheme(), "http" | "https")
        || endpoint.host_str().is_none()
        || endpoint.path() != VM_RUNTIME_OPERATION_PATH
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
    {
        return Err("VM runtime endpoint must use the canonical internal API path".to_owned());
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TenantCredentialsFile {
    tenants: BTreeMap<String, TenantCredentialsEntry>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TenantCredentialsEntry {
    ingress_token: String,
    service_access_token: String,
}

fn read_tenant_credentials(path: &Path) -> Result<BTreeMap<String, TenantVmCredentials>, String> {
    let metadata =
        fs::metadata(path).map_err(|_| format!("{VM_CREDENTIALS_FILE_ENV} could not be read"))?;
    if metadata.len() > MAX_CREDENTIALS_FILE_BYTES {
        return Err(format!("{VM_CREDENTIALS_FILE_ENV} is too large"));
    }
    let content = fs::read_to_string(path)
        .map_err(|_| format!("{VM_CREDENTIALS_FILE_ENV} could not be read"))?;
    let document: TenantCredentialsFile = serde_json::from_str(&content)
        .map_err(|_| format!("{VM_CREDENTIALS_FILE_ENV} is invalid"))?;
    if document.tenants.is_empty() {
        return Err(format!("{VM_CREDENTIALS_FILE_ENV} has no tenant entries"));
    }
    document
        .tenants
        .into_iter()
        .map(|(tenant_id, entry)| {
            if !valid_tenant_id(&tenant_id) {
                return Err(format!(
                    "{VM_CREDENTIALS_FILE_ENV} contains an invalid tenant key"
                ));
            }
            Ok((
                tenant_id,
                TenantVmCredentials::new(entry.ingress_token, entry.service_access_token)?,
            ))
        })
        .collect()
}

fn normalize_secret(secret: String, label: &str) -> Result<String, String> {
    let secret = secret.trim();
    if secret.is_empty()
        || secret.len() > 8192
        || secret.bytes().any(|byte| byte.is_ascii_control())
    {
        return Err(format!("VM {label} is invalid"));
    }
    Ok(secret.to_owned())
}

fn valid_tenant_id(value: &str) -> bool {
    !value.trim().is_empty()
        && value.len() <= 128
        && !value.bytes().any(|byte| byte.is_ascii_control())
}

fn unix_time_millis() -> Option<i64> {
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_millis();
    i64::try_from(millis).ok()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used)]

    use super::*;
    use axum::{response::IntoResponse, routing::post, Json, Router};
    use sdkwork_compute_service::{
        ComputeRepository, InMemoryComputeRepository, RuntimeInstanceSpec, RuntimeObservedState,
        RuntimeOperation, RuntimeOperationContext, RuntimeOperationOutcome,
        RuntimeOperationTaskState, RuntimeOperationWorker, RuntimeOperationWorkerResult,
    };
    use serde::Serialize;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    const TENANT: &str = "tenant-1";

    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct TestApiResponse<T> {
        code: i32,
        data: T,
        trace_id: &'static str,
    }

    fn operation_request(deadline_offset_ms: i64) -> RuntimeOperationRequest {
        RuntimeOperationRequest {
            provider_type: "docker".to_owned(),
            node_id: "node-1".to_owned(),
            context: RuntimeOperationContext {
                tenant_id: TENANT.to_owned(),
                subject_id: "user-1".to_owned(),
                project_id: None,
                correlation_id: "trace-1".to_owned(),
                task_id: "task-1".to_owned(),
                operation_id: "operation-1".to_owned(),
                idempotency_key: "idem-1".to_owned(),
                fencing_generation: 3,
                deadline_unix_ms: unix_time_millis().unwrap_or_default() + deadline_offset_ms,
            },
            instance_id: "instance-1".to_owned(),
            provider_instance_id: None,
            operation: RuntimeOperation::Create(RuntimeInstanceSpec {
                image: format!("registry.test/worker@sha256:{}", "a".repeat(64)),
                command: vec!["worker".to_owned()],
                cpu_millis: 1000,
                memory_bytes: 1024 * 1024 * 512,
                disk_bytes: None,
                labels: BTreeMap::new(),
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
            observed_at_unix_ms: unix_time_millis().unwrap_or(1),
            endpoints: Vec::new(),
            metrics: serde_json::Value::Null,
        }
    }

    fn provider(endpoint: Url) -> VmHttpRuntimeOperationProvider {
        VmHttpRuntimeOperationProvider::new(
            endpoint,
            BTreeMap::from([(
                TENANT.to_owned(),
                TenantVmCredentials::new("ingress-secret".to_owned(), "service-token".to_owned())
                    .expect("test credentials are valid"),
            )]),
        )
        .expect("test VM client is valid")
    }

    fn endpoint(address: std::net::SocketAddr) -> Url {
        Url::parse(&format!("http://{address}{VM_RUNTIME_OPERATION_PATH}"))
            .expect("test endpoint is valid")
    }

    async fn spawn_app(app: Router) -> (Url, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test listener binds");
        let address = listener.local_addr().expect("test listener address");
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (endpoint(address), task)
    }

    #[tokio::test]
    async fn posts_the_exact_request_with_tenant_credentials_and_decodes_observation() {
        let captured = Arc::new(tokio::sync::Mutex::new(None::<RuntimeOperationRequest>));
        let handler_state = captured.clone();
        let app = Router::new().route(
            VM_RUNTIME_OPERATION_PATH,
            post(
                move |headers: axum::http::HeaderMap, Json(body): Json<RuntimeOperationRequest>| {
                    let captured = handler_state.clone();
                    async move {
                        assert_eq!(
                            headers
                                .get("x-sdkwork-ingress-token")
                                .and_then(|h| h.to_str().ok()),
                            Some("ingress-secret")
                        );
                        assert_eq!(
                            headers.get("access-token").and_then(|h| h.to_str().ok()),
                            Some("service-token")
                        );
                        *captured.lock().await = Some(body.clone());
                        Json(TestApiResponse {
                            code: 0,
                            data: observation(&body),
                            trace_id: "vm-test",
                        })
                    }
                },
            ),
        );
        let (endpoint, server) = spawn_app(app).await;
        let provider = provider(endpoint);
        let request = operation_request(10_000);

        let result = provider
            .execute(&request)
            .await
            .expect("VM operation succeeds");
        assert_eq!(result.operation_id, request.context.operation_id);
        assert_eq!(result.instance_id, request.instance_id);
        assert_eq!(
            result.fencing_generation,
            request.context.fencing_generation
        );
        assert_eq!(
            result.provider_instance_id.as_deref(),
            Some("provider-instance-1")
        );
        assert_eq!(*captured.lock().await, Some(request));
        server.abort();
    }

    #[tokio::test]
    async fn unknown_outcome_is_not_retried() {
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = calls.clone();
        let app = Router::new().route(
            VM_RUNTIME_OPERATION_PATH,
            post(move || {
                let calls = handler_calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({"code":40902,"title":"unknown","status":409})),
                    )
                }
            }),
        );
        let (endpoint, server) = spawn_app(app).await;
        let provider = provider(endpoint);

        assert_eq!(
            provider.execute(&operation_request(10_000)).await,
            Err(RuntimeProviderError::OutcomeUnknown)
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        server.abort();
    }

    #[tokio::test]
    async fn retries_only_explicit_pre_execution_unavailability_with_same_operation() {
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = calls.clone();
        let app = Router::new().route(
            VM_RUNTIME_OPERATION_PATH,
            post(move |Json(body): Json<RuntimeOperationRequest>| {
                let calls = handler_calls.clone();
                async move {
                    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        (
                            StatusCode::SERVICE_UNAVAILABLE,
                            Json(serde_json::json!({"code":50301,"title":"unavailable","status":503})),
                        )
                            .into_response()
                    } else {
                        (
                            StatusCode::OK,
                            Json(TestApiResponse {
                                code: 0,
                                data: observation(&body),
                                trace_id: "vm-test",
                            }),
                        )
                            .into_response()
                    }
                }
            }),
        );
        let (endpoint, server) = spawn_app(app).await;
        let provider = provider(endpoint);
        let request = operation_request(10_000);

        let result = provider
            .execute(&request)
            .await
            .expect("pre-execution unavailable response is retried");
        assert_eq!(result.operation_id, request.context.operation_id);
        assert_eq!(result.instance_id, request.instance_id);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        server.abort();
    }

    #[tokio::test]
    async fn timeout_after_vm_dispatch_is_unknown_and_not_retried() {
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = calls.clone();
        let app = Router::new().route(
            VM_RUNTIME_OPERATION_PATH,
            post(move |Json(body): Json<RuntimeOperationRequest>| {
                let calls = handler_calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    sleep(Duration::from_millis(100)).await;
                    Json(TestApiResponse {
                        code: 0,
                        data: observation(&body),
                        trace_id: "vm-test",
                    })
                }
            }),
        );
        let (endpoint, server) = spawn_app(app).await;
        let provider = provider(endpoint);

        assert_eq!(
            provider.execute(&operation_request(30)).await,
            Err(RuntimeProviderError::OutcomeUnknown)
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        server.abort();
    }

    #[tokio::test]
    async fn task_without_tenant_credentials_fails_before_network_dispatch() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test listener binds");
        let endpoint = endpoint(listener.local_addr().expect("test listener address"));
        drop(listener);
        let provider = provider(endpoint);
        let mut request = operation_request(10_000);
        request.context.tenant_id = "tenant-without-credential".to_owned();

        assert_eq!(
            provider.execute(&request).await,
            Err(RuntimeProviderError::Rejected)
        );
    }

    #[tokio::test]
    async fn compute_worker_claims_vm_task_and_commits_observation_with_lease_cas() {
        let app = Router::new().route(
            VM_RUNTIME_OPERATION_PATH,
            post(|Json(body): Json<RuntimeOperationRequest>| async move {
                Json(TestApiResponse {
                    code: 0,
                    data: observation(&body),
                    trace_id: "vm-test",
                })
            }),
        );
        let (endpoint, server) = spawn_app(app).await;
        let provider: Arc<dyn RuntimeOperationProvider> = Arc::new(provider(endpoint));
        let repository = Arc::new(InMemoryComputeRepository::new());
        let repository_port = Arc::clone(&repository) as Arc<dyn ComputeRepository>;
        let request = operation_request(10_000);
        repository_port
            .enqueue_runtime_operation(request.clone())
            .await
            .expect("runtime task is durably enqueued");
        let worker = RuntimeOperationWorker::new(
            "vm-http-worker-1",
            Arc::clone(&repository_port),
            [("*".to_owned(), provider)],
        )
        .expect("worker composition succeeds");

        assert!(matches!(
            worker.run_once().await,
            Ok(RuntimeOperationWorkerResult::Succeeded)
        ));
        let task = repository_port
            .get_runtime_operation(TENANT, "operation-1")
            .await
            .expect("task query succeeds")
            .expect("task remains persisted");
        assert_eq!(task.state, RuntimeOperationTaskState::Succeeded);
        assert_eq!(task.request, request);
        assert_eq!(task.attempts, 1);
        assert_eq!(task.lease_generation, 1);
        assert_eq!(task.worker_id, None);
        assert_eq!(task.lease_expires_at_unix_ms, None);
        let stored_observation = task.observation.expect("VM observation is committed");
        assert_eq!(
            stored_observation.operation_id,
            task.request.context.operation_id
        );
        assert_eq!(stored_observation.instance_id, task.request.instance_id);
        assert_eq!(
            stored_observation.fencing_generation,
            task.request.context.fencing_generation
        );
        server.abort();
    }

    #[tokio::test]
    async fn compute_worker_persists_ambiguous_vm_result_as_outcome_unknown() {
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = calls.clone();
        let app = Router::new().route(
            VM_RUNTIME_OPERATION_PATH,
            post(move || {
                let calls = handler_calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({"code":40902,"title":"unknown","status":409})),
                    )
                }
            }),
        );
        let (endpoint, server) = spawn_app(app).await;
        let provider: Arc<dyn RuntimeOperationProvider> = Arc::new(provider(endpoint));
        let repository = Arc::new(InMemoryComputeRepository::new());
        let repository_port = Arc::clone(&repository) as Arc<dyn ComputeRepository>;
        repository_port
            .enqueue_runtime_operation(operation_request(10_000))
            .await
            .expect("runtime task is durably enqueued");
        let worker = RuntimeOperationWorker::new(
            "vm-http-worker-unknown",
            Arc::clone(&repository_port),
            [("*".to_owned(), provider)],
        )
        .expect("worker composition succeeds");

        assert!(matches!(
            worker.run_once().await,
            Ok(RuntimeOperationWorkerResult::OutcomeUnknown)
        ));
        let task = repository_port
            .get_runtime_operation(TENANT, "operation-1")
            .await
            .expect("task query succeeds")
            .expect("task remains persisted");
        assert_eq!(task.state, RuntimeOperationTaskState::OutcomeUnknown);
        assert_eq!(task.attempts, 1);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        server.abort();
    }

    #[test]
    fn endpoint_configuration_uses_only_the_canonical_internal_path() {
        let endpoint = runtime_endpoint("http://127.0.0.1:4810").expect("valid service origin");
        assert_eq!(endpoint.path(), VM_RUNTIME_OPERATION_PATH);
        assert!(runtime_endpoint("http://127.0.0.1:4810/api/v1").is_err());
        assert!(runtime_endpoint("http://user:password@127.0.0.1:4810").is_err());
    }

    #[test]
    fn vm_problem_codes_preserve_known_failure_and_unknown_outcome_semantics() {
        let operation = RuntimeOperationKind::Create;
        assert_eq!(
            map_vm_problem(
                StatusCode::UNPROCESSABLE_ENTITY,
                Some(&VmProblemDetail { code: Some(42201) }),
                operation,
            ),
            RuntimeProviderError::Unsupported { operation }
        );
        assert_eq!(
            map_vm_problem(
                StatusCode::REQUEST_TIMEOUT,
                Some(&VmProblemDetail { code: Some(40801) }),
                operation,
            ),
            RuntimeProviderError::DeadlineExceededBeforeExecution
        );
        assert_eq!(
            map_vm_problem(StatusCode::BAD_GATEWAY, None, operation),
            RuntimeProviderError::OutcomeUnknown
        );
    }

    #[test]
    fn credentials_file_requires_both_nonempty_tokens_per_tenant() {
        let entry = TenantVmCredentials::new("ingress".to_owned(), "service".to_owned())
            .expect("valid tenant credentials");
        assert!(TenantVmCredentials::new(" ".to_owned(), "service".to_owned()).is_err());
        assert!(valid_tenant_id(TENANT));
        assert!(!valid_tenant_id("tenant\n1"));
        assert_eq!(entry.ingress_token, "ingress");
    }

    #[test]
    fn iam_validation_rejects_end_user_and_cross_tenant_credentials() {
        use sdkwork_web_core::{WebAuthLevel, WebRequestPrincipal, WebSubjectType};

        let ingress = WebRequestPrincipal::builder()
            .tenant_id(TENANT)
            .user_id("api-key-subject")
            .app_id("sdkwork-vm")
            .auth_level(WebAuthLevel::ApiKey)
            .subject_type(WebSubjectType::ApiKey)
            .build();
        let service = WebRequestPrincipal::builder()
            .tenant_id(TENANT)
            .user_id("vm-service")
            .app_id("sdkwork-vm")
            .subject_type(WebSubjectType::Service)
            .build();
        assert!(validate_iam_credential_principals(TENANT, &ingress, &service).is_ok());

        let mut end_user = service.clone();
        end_user.subject.subject_type = WebSubjectType::User;
        assert!(validate_iam_credential_principals(TENANT, &ingress, &end_user).is_err());

        let other_tenant = WebRequestPrincipal::builder()
            .tenant_id("tenant-other")
            .user_id("vm-service-other")
            .app_id("sdkwork-vm")
            .subject_type(WebSubjectType::Service)
            .build();
        assert!(validate_iam_credential_principals(TENANT, &ingress, &other_tenant).is_err());
    }
}
