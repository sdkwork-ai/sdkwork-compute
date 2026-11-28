use std::collections::BTreeMap;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

/// A request context supplied by the authorized Compute boundary.
///
/// Implementations must not infer tenant or subject scope from provider
/// configuration or untrusted transport headers.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeOperationContext {
    pub tenant_id: String,
    pub subject_id: String,
    #[serde(default)]
    pub project_id: Option<String>,
    pub correlation_id: String,
    pub task_id: String,
    pub operation_id: String,
    /// Stable opaque token for retries of the same persisted operation.
    /// Implementations must not include it in logs or metrics.
    pub idempotency_key: String,
    /// Monotonically increasing Compute fencing generation for this instance.
    pub fencing_generation: i64,
    /// Absolute deadline as Unix milliseconds.
    pub deadline_unix_ms: i64,
}

/// Requested operation against a provider-owned runtime instance.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "spec", rename_all = "snake_case")]
pub enum RuntimeOperation {
    Create(RuntimeInstanceSpec),
    Start,
    Stop,
    Restart,
    Delete,
    Inspect,
}

impl RuntimeOperation {
    /// Returns the operation kind without exposing operation payload details.
    #[must_use]
    pub fn kind(&self) -> RuntimeOperationKind {
        match self {
            Self::Create(_) => RuntimeOperationKind::Create,
            Self::Start => RuntimeOperationKind::Start,
            Self::Stop => RuntimeOperationKind::Stop,
            Self::Restart => RuntimeOperationKind::Restart,
            Self::Delete => RuntimeOperationKind::Delete,
            Self::Inspect => RuntimeOperationKind::Inspect,
        }
    }
}

/// Stable operation names used in capabilities and sanitized errors.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeOperationKind {
    Create,
    Start,
    Stop,
    Restart,
    Delete,
    Inspect,
}

/// Resource and image inputs required to create a runtime instance.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeInstanceSpec {
    pub image: String,
    #[serde(default)]
    pub command: Vec<String>,
    pub cpu_millis: u32,
    pub memory_bytes: u64,
    #[serde(default)]
    pub disk_bytes: Option<u64>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

/// One requested runtime operation for a Compute-owned instance.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeOperationRequest {
    /// Stable provider family selected for the target node, such as `docker`.
    pub provider_type: String,
    /// Compute-owned node identity selected by scheduling.
    pub node_id: String,
    pub context: RuntimeOperationContext,
    pub instance_id: String,
    #[serde(default)]
    pub provider_instance_id: Option<String>,
    pub operation: RuntimeOperation,
}

/// Validates identity, deadline, and bounded text fields before task persistence.
///
/// # Errors
///
/// Returns `Rejected` when trusted Compute context is incomplete or malformed.
pub fn validate_runtime_operation_request(
    request: &RuntimeOperationRequest,
) -> Result<(), RuntimeProviderError> {
    let context = &request.context;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| RuntimeProviderError::Rejected)?
        .as_millis();
    let deadline =
        u128::try_from(context.deadline_unix_ms).map_err(|_| RuntimeProviderError::Rejected)?;
    let valid_project = context
        .project_id
        .as_deref()
        .is_none_or(valid_runtime_identifier);
    if !valid_runtime_identifier(&request.provider_type)
        || !valid_runtime_identifier(&request.node_id)
        || !valid_runtime_identifier(&request.instance_id)
        || request
            .provider_instance_id
            .as_deref()
            .is_some_and(|value| !valid_runtime_identifier(value))
        || !valid_runtime_identifier(&context.tenant_id)
        || !valid_runtime_identifier(&context.subject_id)
        || !valid_project
        || !valid_runtime_identifier(&context.correlation_id)
        || !valid_runtime_identifier(&context.task_id)
        || !valid_runtime_identifier(&context.operation_id)
        || !valid_runtime_identifier(&context.idempotency_key)
        || context.fencing_generation < 0
        || deadline <= now
    {
        return Err(RuntimeProviderError::Rejected);
    }
    Ok(())
}

/// Outcome classification returned alongside the provider observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeOperationOutcome {
    /// The provider applied the requested operation.
    Applied,
    /// The provider had already applied the requested operation.
    AlreadyApplied,
    /// The provider accepted work that has not reached a terminal state.
    Accepted,
    /// The provider state was observed without applying a mutation.
    Observed,
}

/// Normalized provider-observed runtime state.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeObservedState {
    Unknown,
    Created,
    Running,
    Paused,
    Restarting,
    Removing,
    Exited,
    Dead,
}

/// A network endpoint reported by a runtime provider.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeEndpoint {
    pub name: String,
    pub protocol: String,
    pub address: String,
    pub port: u16,
    pub is_public: bool,
}

/// Provider observation correlated to the operation and fencing generation.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeOperationObservation {
    pub operation_id: String,
    pub instance_id: String,
    pub fencing_generation: i64,
    #[serde(default)]
    pub provider_instance_id: Option<String>,
    pub outcome: RuntimeOperationOutcome,
    pub state: RuntimeObservedState,
    pub observed_at_unix_ms: i64,
    #[serde(default)]
    pub endpoints: Vec<RuntimeEndpoint>,
    #[serde(default)]
    pub metrics: Value,
}

/// Validates that a provider observation is correlated to its Compute request.
///
/// This check only validates the execution-port response. It does not persist
/// the observation, acquire a lease, or perform a fencing/CAS commit.
pub fn validate_runtime_operation_observation(
    request: &RuntimeOperationRequest,
    observation: &RuntimeOperationObservation,
) -> Result<(), RuntimeProviderError> {
    if !valid_runtime_identifier(&request.context.operation_id)
        || !valid_runtime_identifier(&request.instance_id)
        || !valid_runtime_identifier(&observation.operation_id)
        || !valid_runtime_identifier(&observation.instance_id)
    {
        return Err(RuntimeProviderError::InvalidResponse);
    }

    if observation.operation_id != request.context.operation_id
        || observation.instance_id != request.instance_id
        || observation.fencing_generation != request.context.fencing_generation
        || observation.observed_at_unix_ms <= 0
    {
        return Err(RuntimeProviderError::InvalidResponse);
    }

    if let Some(provider_instance_id) = observation.provider_instance_id.as_deref() {
        if !valid_runtime_identifier(provider_instance_id)
            || request
                .provider_instance_id
                .as_deref()
                .is_some_and(|expected| expected != provider_instance_id)
        {
            return Err(RuntimeProviderError::InvalidResponse);
        }
    }

    if observation.endpoints.len() > 64
        || observation.endpoints.iter().any(|endpoint| {
            !valid_runtime_identifier(&endpoint.name)
                || endpoint.name.len() > 64
                || !matches!(endpoint.protocol.as_str(), "tcp" | "udp" | "http" | "https")
                || !valid_runtime_endpoint_address(&endpoint.address)
                || endpoint.address.len() > 256
                || endpoint.port == 0
        })
        || !valid_runtime_metrics(&observation.metrics)
    {
        return Err(RuntimeProviderError::InvalidResponse);
    }

    let create_applied = matches!(request.operation, RuntimeOperation::Create(_))
        && matches!(
            observation.outcome,
            RuntimeOperationOutcome::Applied | RuntimeOperationOutcome::AlreadyApplied
        );
    if create_applied {
        let provider_instance_id_is_valid = observation
            .provider_instance_id
            .as_deref()
            .map(valid_runtime_identifier)
            .unwrap_or(false);
        if !provider_instance_id_is_valid {
            return Err(RuntimeProviderError::InvalidResponse);
        }
    }

    Ok(())
}

fn valid_runtime_metrics(metrics: &Value) -> bool {
    match metrics {
        Value::Null => true,
        Value::Object(entries) => {
            entries.len() <= 64
                && entries.iter().all(|(key, value)| {
                    !key.is_empty()
                        && key.len() <= 64
                        && key.bytes().all(|byte| {
                            byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_'
                        })
                        && value.as_f64().is_some_and(f64::is_finite)
                })
        }
        _ => false,
    }
}

fn valid_runtime_endpoint_address(address: &str) -> bool {
    if address.contains('@')
        || address.contains("://")
        || address.contains('/')
        || address.contains('?')
        || address.contains('#')
    {
        return false;
    }

    let ip_address = address
        .strip_prefix('[')
        .and_then(|value| value.strip_suffix(']'))
        .unwrap_or(address);
    if ip_address.parse::<std::net::IpAddr>().is_ok() {
        return true;
    }

    let hostname = address.strip_suffix('.').unwrap_or(address);
    !hostname.is_empty()
        && hostname.len() <= 253
        && hostname.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
                && label
                    .bytes()
                    .next()
                    .is_some_and(|byte| byte.is_ascii_alphanumeric())
                && label
                    .bytes()
                    .next_back()
                    .is_some_and(|byte| byte.is_ascii_alphanumeric())
        })
}

fn valid_runtime_identifier(value: &str) -> bool {
    !value.trim().is_empty()
        && value.len() <= 256
        && !value.bytes().any(|byte| byte.is_ascii_control())
}

/// Sanitized provider failures. Errors intentionally contain no free-form
/// provider messages that could disclose credentials, host paths, or payloads.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeProviderError {
    /// The adapter does not implement the operation.
    #[error("runtime provider does not support {operation:?}")]
    Unsupported { operation: RuntimeOperationKind },
    /// The request missed its deadline before provider execution began.
    #[error("runtime operation deadline elapsed before execution")]
    DeadlineExceededBeforeExecution,
    /// Provider state conflicts with the requested operation.
    #[error("runtime operation conflicts with provider state")]
    Conflict,
    /// The provider instance does not exist.
    #[error("runtime instance was not found by the provider")]
    NotFound,
    /// The provider rejected request parameters.
    #[error("runtime provider rejected the operation")]
    Rejected,
    /// The provider could not be reached or did not complete the request.
    #[error("runtime provider is unavailable")]
    Unavailable,
    /// The provider may have applied the operation and must be inspected before retry.
    #[error("runtime operation outcome is unknown and requires reconciliation")]
    OutcomeUnknown,
    /// The provider response did not satisfy this contract.
    #[error("runtime provider returned an invalid response")]
    InvalidResponse,
}

/// Executes runtime operations without owning Compute instance or node records.
#[async_trait]
pub trait RuntimeOperationProvider: Send + Sync {
    /// Executes one persisted Compute operation and returns a normalized
    /// observation. Retries must reuse its operation id and idempotency key.
    ///
    /// Implementations must enforce the absolute deadline before dispatch. If
    /// execution may have reached the provider when a timeout or transport
    /// failure occurs, they must return [`RuntimeProviderError::OutcomeUnknown`]
    /// so Compute inspects state before retrying. Compute remains the final
    /// authority for committing observations and must reject responses whose
    /// task lease, fencing generation, or instance version is stale.
    async fn execute(
        &self,
        request: &RuntimeOperationRequest,
    ) -> Result<RuntimeOperationObservation, RuntimeProviderError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> RuntimeOperationRequest {
        RuntimeOperationRequest {
            provider_type: "docker".to_owned(),
            node_id: "node-1".to_owned(),
            context: RuntimeOperationContext {
                tenant_id: "tenant-1".to_owned(),
                subject_id: "subject-1".to_owned(),
                project_id: None,
                correlation_id: "trace-1".to_owned(),
                task_id: "task-1".to_owned(),
                operation_id: "operation-1".to_owned(),
                idempotency_key: "idempotency-1".to_owned(),
                fencing_generation: 3,
                deadline_unix_ms: 1_888_000_000_000,
            },
            instance_id: "instance-1".to_owned(),
            provider_instance_id: None,
            operation: RuntimeOperation::Create(RuntimeInstanceSpec {
                image: "busybox@sha256:immutable".to_owned(),
                command: Vec::new(),
                cpu_millis: 100,
                memory_bytes: 1024,
                disk_bytes: None,
                labels: BTreeMap::new(),
            }),
        }
    }

    fn observation() -> RuntimeOperationObservation {
        RuntimeOperationObservation {
            operation_id: "operation-1".to_owned(),
            instance_id: "instance-1".to_owned(),
            fencing_generation: 3,
            provider_instance_id: Some("provider-instance-1".to_owned()),
            outcome: RuntimeOperationOutcome::Applied,
            state: RuntimeObservedState::Created,
            observed_at_unix_ms: 1_888_000_000_001,
            endpoints: Vec::new(),
            metrics: Value::Null,
        }
    }

    #[test]
    fn accepts_correlated_create_observation() {
        assert_eq!(
            validate_runtime_operation_observation(&request(), &observation()),
            Ok(())
        );
    }

    #[test]
    fn rejects_mismatched_operation_id() {
        let mut response = observation();
        response.operation_id = "other-operation".to_owned();

        assert_eq!(
            validate_runtime_operation_observation(&request(), &response),
            Err(RuntimeProviderError::InvalidResponse)
        );
    }

    #[test]
    fn rejects_stale_fencing_generation() {
        let mut response = observation();
        response.fencing_generation = 2;

        assert_eq!(
            validate_runtime_operation_observation(&request(), &response),
            Err(RuntimeProviderError::InvalidResponse)
        );
    }

    #[test]
    fn rejects_non_positive_observation_timestamp() {
        let mut response = observation();
        response.observed_at_unix_ms = 0;

        assert_eq!(
            validate_runtime_operation_observation(&request(), &response),
            Err(RuntimeProviderError::InvalidResponse)
        );
    }

    #[test]
    fn rejects_create_without_provider_instance_id() {
        let mut response = observation();
        response.provider_instance_id = None;

        assert_eq!(
            validate_runtime_operation_observation(&request(), &response),
            Err(RuntimeProviderError::InvalidResponse)
        );
    }

    #[test]
    fn rejects_empty_request_operation_id() {
        let mut operation_request = request();
        operation_request.context.operation_id.clear();

        assert_eq!(
            validate_runtime_operation_observation(&operation_request, &observation()),
            Err(RuntimeProviderError::InvalidResponse)
        );
    }

    #[test]
    fn rejects_empty_provider_instance_id() {
        let mut response = observation();
        response.provider_instance_id = Some(String::new());

        assert_eq!(
            validate_runtime_operation_observation(&request(), &response),
            Err(RuntimeProviderError::InvalidResponse)
        );
    }

    #[test]
    fn rejects_observation_metrics_that_contain_untyped_strings() {
        let mut response = observation();
        response.metrics = serde_json::json!({ "credential": "secret-value" });
        assert_eq!(
            validate_runtime_operation_observation(&request(), &response),
            Err(RuntimeProviderError::InvalidResponse)
        );
    }

    #[test]
    fn rejects_provider_endpoint_credentials() {
        let mut response = observation();
        response.endpoints.push(RuntimeEndpoint {
            name: "api".to_owned(),
            protocol: "https".to_owned(),
            address: "https://user:password@example.test".to_owned(),
            port: 443,
            is_public: false,
        });
        assert_eq!(
            validate_runtime_operation_observation(&request(), &response),
            Err(RuntimeProviderError::InvalidResponse)
        );
    }

    #[test]
    fn accepts_ip_and_dns_endpoint_addresses() {
        let mut response = observation();
        response.endpoints = vec![
            RuntimeEndpoint {
                name: "api".to_owned(),
                protocol: "https".to_owned(),
                address: "2001:db8::1".to_owned(),
                port: 443,
                is_public: false,
            },
            RuntimeEndpoint {
                name: "metrics".to_owned(),
                protocol: "http".to_owned(),
                address: "metrics.internal.example".to_owned(),
                port: 9090,
                is_public: false,
            },
        ];
        assert_eq!(
            validate_runtime_operation_observation(&request(), &response),
            Ok(())
        );
    }

    #[test]
    fn accepts_bounded_numeric_runtime_metrics() {
        let mut response = observation();
        response.metrics = serde_json::json!({ "cpu_millis": 250, "memory_bytes": 1024 });
        assert_eq!(
            validate_runtime_operation_observation(&request(), &response),
            Ok(())
        );
    }
}
