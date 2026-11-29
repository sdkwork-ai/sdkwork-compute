//! Bounded worker that executes Compute-owned runtime operation tasks.

use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{collections::BTreeMap, sync::Arc};

use tokio::time::{timeout_at, Instant};

use crate::{
    validate_runtime_operation_observation, ComputeRepository, ComputeRepositoryError,
    RuntimeOperationProvider, RuntimeOperationTaskClaim, RuntimeOperationWorkerResult,
    RuntimeProviderError,
};

/// Executes one queued Compute runtime operation per `run_once` call.
///
/// The worker commits only while its repository lease and generation remain
/// current. A task whose operation deadline expires is recorded as
/// `outcome_unknown` and is never automatically retried.
pub struct RuntimeOperationWorker {
    worker_id: String,
    repository: Arc<dyn ComputeRepository>,
    providers: BTreeMap<String, Arc<dyn RuntimeOperationProvider>>,
}

impl RuntimeOperationWorker {
    /// Composes one worker with its configured provider implementations.
    ///
    /// # Errors
    ///
    /// Returns `InvalidRuntimeOperation` for an invalid worker identity or a
    /// duplicate/invalid provider type.
    pub fn new(
        worker_id: impl Into<String>,
        repository: Arc<dyn ComputeRepository>,
        providers: impl IntoIterator<Item = (String, Arc<dyn RuntimeOperationProvider>)>,
    ) -> Result<Self, ComputeRepositoryError> {
        let worker_id = worker_id.into();
        if !valid_identity(&worker_id) {
            return Err(ComputeRepositoryError::InvalidRuntimeOperation);
        }
        let mut registry = BTreeMap::new();
        for (provider_type, provider) in providers {
            let provider_type = provider_type.trim().to_ascii_lowercase();
            if !valid_identity(&provider_type) || registry.insert(provider_type, provider).is_some()
            {
                return Err(ComputeRepositoryError::InvalidRuntimeOperation);
            }
        }
        Ok(Self {
            worker_id,
            repository,
            providers: registry,
        })
    }

    /// Claims and executes at most one task.
    ///
    /// Provider calls happen after the claim transaction has committed. The
    /// persisted operation deadline is the finite lease boundary. If execution
    /// outlives that deadline, the compare-and-set result commit fails and a
    /// later worker pass records the task as `outcome_unknown`.
    ///
    /// # Errors
    ///
    /// Returns repository failures. Provider failures are persisted on the
    /// task and reflected in [`RuntimeOperationWorkerResult`].
    pub async fn run_once(&self) -> Result<RuntimeOperationWorkerResult, ComputeRepositoryError> {
        let Some(claim) = self
            .repository
            .claim_next_runtime_operation(&self.worker_id)
            .await?
        else {
            return Ok(RuntimeOperationWorkerResult::Idle);
        };

        let provider_type = claim.request.provider_type.to_ascii_lowercase();
        let Some(provider) = self
            .providers
            .get(&provider_type)
            .or_else(|| self.providers.get("*"))
        else {
            return self
                .finish_failure(
                    &claim,
                    RuntimeProviderError::Unsupported {
                        operation: claim.request.operation.kind(),
                    },
                )
                .await;
        };

        let remaining_ms = claim
            .lease_expires_at_unix_ms
            .saturating_sub(unix_time_millis()?);
        if remaining_ms <= 0 {
            return Ok(RuntimeOperationWorkerResult::LeaseLost);
        }
        let deadline = Instant::now()
            .checked_add(Duration::from_millis(
                u64::try_from(remaining_ms).unwrap_or(u64::MAX),
            ))
            .ok_or_else(|| ComputeRepositoryError::InvalidRuntimeOperation)?;
        let provider_result = match timeout_at(deadline, provider.execute(&claim.request)).await {
            Ok(result) => result,
            Err(_) => Err(RuntimeProviderError::OutcomeUnknown),
        };
        match provider_result {
            Ok(observation) => {
                if validate_runtime_operation_observation(&claim.request, &observation).is_err() {
                    return self
                        .finish_failure(&claim, RuntimeProviderError::InvalidResponse)
                        .await;
                }
                let committed = self
                    .repository
                    .complete_runtime_operation(&claim, observation)
                    .await?;
                Ok(if committed {
                    RuntimeOperationWorkerResult::Succeeded
                } else {
                    RuntimeOperationWorkerResult::LeaseLost
                })
            }
            Err(failure) => self.finish_failure(&claim, failure).await,
        }
    }

    async fn finish_failure(
        &self,
        claim: &RuntimeOperationTaskClaim,
        failure: RuntimeProviderError,
    ) -> Result<RuntimeOperationWorkerResult, ComputeRepositoryError> {
        let outcome_unknown = failure == RuntimeProviderError::OutcomeUnknown;
        let committed = self
            .repository
            .fail_runtime_operation(claim, failure)
            .await?;
        Ok(if !committed {
            RuntimeOperationWorkerResult::LeaseLost
        } else if outcome_unknown {
            RuntimeOperationWorkerResult::OutcomeUnknown
        } else {
            RuntimeOperationWorkerResult::Failed
        })
    }
}

fn valid_identity(value: &str) -> bool {
    !value.trim().is_empty()
        && value.len() <= 128
        && !value.bytes().any(|byte| byte.is_ascii_control())
}

fn unix_time_millis() -> Result<i64, ComputeRepositoryError> {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| ComputeRepositoryError::operation_failed("runtime_worker_clock", error))?
        .as_millis();
    i64::try_from(millis)
        .map_err(|error| ComputeRepositoryError::operation_failed("runtime_worker_clock", error))
}
