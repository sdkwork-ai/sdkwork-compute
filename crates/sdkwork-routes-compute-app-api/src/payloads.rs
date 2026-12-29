//! Wire payloads for the Compute app-api surface.
//!
//! Request shapes are separate from the domain commands: identity fields
//! (`tenantId`, `subjectId`, `projectId`) are never accepted from the body or
//! query. Enum values cross the boundary in their `lower_snake_case` spelling.
//! All 64-bit wire fields serialize as decimal strings (`API_SPEC.md` §13.6).

use std::collections::BTreeMap;

use sdkwork_compute_service::{
    ComputeAllocation, ComputeImage, ComputeInstance, ComputeOffering, ComputeResourcePool,
    RuntimeOperationKind, RuntimeOperationTask, RuntimeOperationTaskState,
};
use sdkwork_utils_rust::{validated_offset_list_params, OffsetListPageParams};
use serde::{Deserialize, Deserializer, Serialize};

use crate::errors::ComputeAppApiError;

const INSTANCE_STATES: &[&str] = &[
    "pending",
    "running",
    "stopping",
    "stopped",
    "shutting_down",
    "terminated",
    "failed",
];

/// One validated offset window.
#[derive(Debug, Clone, Copy)]
pub struct ValidatedOffsetPage {
    pub params: OffsetListPageParams,
    pub page: u32,
    pub page_size: u32,
}

impl ValidatedOffsetPage {
    /// Converts the validated page into `(limit, offset)` for the repository.
    ///
    /// # Errors
    ///
    /// Returns [`ComputeAppApiError`] when the computed window overflows.
    pub fn limit_offset(&self) -> Result<(i64, i64), ComputeAppApiError> {
        let limit = i64::from(self.page_size);
        let offset = i64::from(self.page.saturating_sub(1))
            .checked_mul(limit)
            .ok_or_else(|| ComputeAppApiError::bad_request("page is out of range"))?;
        Ok((limit, offset))
    }
}

fn offset_params(
    page: Option<i32>,
    page_size: Option<i32>,
) -> Result<ValidatedOffsetPage, ComputeAppApiError> {
    let params =
        validated_offset_list_params(page.map(i64::from), page_size.map(i64::from)).map_err(
            |_| {
                ComputeAppApiError::bad_request(
                    "page must be between 1 and 10000 and page_size must be between 1 and 200",
                )
            },
        )?;
    let page = u32::try_from(params.page)
        .map_err(|_| ComputeAppApiError::bad_request("page is out of range"))?;
    let page_size = u32::try_from(params.page_size)
        .map_err(|_| ComputeAppApiError::bad_request("page_size is out of range"))?;
    Ok(ValidatedOffsetPage {
        params,
        page,
        page_size,
    })
}

/// `GET /app/v3/api/compute/instances` query.
///
/// The listing is always narrowed to the verified caller, so no owner
/// parameter exists.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstanceListQuery {
    pub page: Option<i32>,
    pub page_size: Option<i32>,
    pub state: Option<String>,
    pub availability_zone: Option<String>,
    pub instance_type_id: Option<String>,
}

impl InstanceListQuery {
    /// # Errors
    ///
    /// Returns [`ComputeAppApiError`] when pagination or filter values are invalid.
    pub fn validated(&self) -> Result<(ValidatedOffsetPage, Option<String>), ComputeAppApiError> {
        let page = offset_params(self.page, self.page_size)?;
        let state = self
            .state
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| {
                if INSTANCE_STATES.contains(&value) {
                    Ok(value.to_owned())
                } else {
                    Err(ComputeAppApiError::bad_request(
                        "state must be one of pending, running, stopping, stopped, shutting_down, terminated, failed",
                    ))
                }
            })
            .transpose()?;
        Ok((page, state))
    }
}

/// `GET /app/v3/api/compute/{instance_types,images,resource_pools}` query.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogListQuery {
    pub page: Option<i32>,
    pub page_size: Option<i32>,
    pub status: Option<String>,
    pub provider_type: Option<String>,
    pub architecture: Option<String>,
    pub virtualization_type: Option<String>,
}

impl CatalogListQuery {
    /// # Errors
    ///
    /// Returns [`ComputeAppApiError`] when pagination is outside the standard bounds.
    pub fn offset(&self) -> Result<ValidatedOffsetPage, ComputeAppApiError> {
        offset_params(self.page, self.page_size)
    }

    /// Defaults catalog listings to active entries when no status is supplied.
    #[must_use]
    pub fn effective_status(&self) -> Option<String> {
        match self
            .status
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            Some(status) => Some(status.to_owned()),
            None => Some("active".to_owned()),
        }
    }

    #[must_use]
    pub fn trimmed(value: &Option<String>) -> Option<String> {
        value
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
    }
}

fn deserialize_optional_int64_lenient<'de, D>(
    deserializer: D,
) -> Result<Option<i64>, D::Error>
where
    D: Deserializer<'de>,
{
    use serde::de::{self, Visitor};
    use std::fmt;

    struct Int64ValueVisitor;

    impl Visitor<'_> for Int64ValueVisitor {
        type Value = i64;

        fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
            formatter.write_str("an int64 decimal string")
        }

        fn visit_i64<E: de::Error>(self, value: i64) -> Result<Self::Value, E> {
            Ok(value)
        }

        fn visit_u64<E: de::Error>(self, value: u64) -> Result<Self::Value, E> {
            i64::try_from(value).map_err(|_| E::custom("int64 value out of range"))
        }

        fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
            value
                .parse::<i64>()
                .map_err(|_| E::custom("int64 must be a decimal string"))
        }
    }

    struct OptionalInt64Visitor;

    impl<'de> Visitor<'de> for OptionalInt64Visitor {
        type Value = Option<i64>;

        fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
            formatter.write_str("an optional int64 decimal string")
        }

        fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
            deserializer.deserialize_any(Int64ValueVisitor).map(Some)
        }
    }

    deserializer.deserialize_option(OptionalInt64Visitor)
}

/// `POST /app/v3/api/compute/instances` body (AWS RunInstances equivalent).
///
/// The idempotency token is supplied through the `Idempotency-Key` header, not
/// the body. Tenant, subject, and project scope come from the verified context.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RunInstanceBody {
    pub instance_type_id: String,
    pub image_id: String,
    #[serde(default)]
    pub availability_zone: Option<String>,
    #[serde(default)]
    pub purpose: Option<String>,
    #[serde(default)]
    pub consumer_domain: Option<String>,
    #[serde(default)]
    pub consumer_ref: Option<String>,
    #[serde(default)]
    pub requested_target: Option<String>,
    #[serde(default)]
    pub command: Vec<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default = "default_empty_object")]
    pub tags: serde_json::Value,
    #[serde(default)]
    pub lease_expires_at: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_int64_lenient")]
    pub deadline_unix_ms: Option<i64>,
}

/// `POST /app/v3/api/compute/instances/{instanceId}/{start,stop,reboot,terminate}` body.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InstanceLifecycleBody {
    #[serde(default, deserialize_with = "deserialize_optional_int64_lenient")]
    pub deadline_unix_ms: Option<i64>,
}

fn default_empty_object() -> serde_json::Value {
    serde_json::Value::Object(serde_json::Map::new())
}

/// One compute instance as exposed on the app-api wire.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ComputeInstanceView {
    pub instance_id: String,
    pub owned_by: String,
    pub purpose: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offering_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub availability_zone: Option<String>,
    pub architecture: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider_instance_id: Option<String>,
    pub provider_type: String,
    pub vcpu: i32,
    #[serde(with = "sdkwork_utils_rust::serde_int64")]
    pub memory_mb: i64,
    #[serde(with = "sdkwork_utils_rust::serde_int64")]
    pub disk_mb: i64,
    pub gpu_count: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu_type: Option<String>,
    pub assurance_level: String,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state_reason: Option<String>,
    pub termination_protection: bool,
    pub tags: serde_json::Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub renewed_until: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub launched_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stopped_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub terminated_at: Option<String>,
    pub endpoints: Vec<serde_json::Value>,
    pub metrics: serde_json::Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_ref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_failure: Option<String>,
    #[serde(with = "sdkwork_utils_rust::serde_int64")]
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
}

impl From<&ComputeInstance> for ComputeInstanceView {
    fn from(instance: &ComputeInstance) -> Self {
        Self {
            instance_id: instance.instance_id.clone(),
            owned_by: instance.owned_by.clone(),
            purpose: instance.purpose.clone(),
            offering_id: instance.offering_id.clone(),
            node_id: instance.node_id.clone(),
            project_id: instance.project_id.clone(),
            availability_zone: instance.availability_zone.clone(),
            architecture: instance.architecture.clone(),
            image_id: instance.image_id.clone(),
            provider_instance_id: instance.provider_instance_id.clone(),
            provider_type: instance.provider_type.clone(),
            vcpu: instance.vcpu,
            memory_mb: instance.memory_mb,
            disk_mb: instance.disk_mb,
            gpu_count: instance.gpu_count,
            gpu_type: instance.gpu_type.clone(),
            assurance_level: instance.assurance_level.clone(),
            state: instance.state.clone(),
            state_reason: instance.state_reason.clone(),
            termination_protection: instance.termination_protection,
            tags: instance.tags.clone(),
            expires_at: instance.expires_at.clone(),
            renewed_until: instance.renewed_until.clone(),
            launched_at: instance.launched_at.clone(),
            stopped_at: instance.stopped_at.clone(),
            terminated_at: instance.terminated_at.clone(),
            endpoints: instance.endpoints.clone(),
            metrics: instance.metrics.clone(),
            workspace_ref: instance.workspace_ref.clone(),
            last_failure: instance.last_failure.clone(),
            version: instance.version,
            created_at: instance.created_at.clone(),
            updated_at: instance.updated_at.clone(),
        }
    }
}

/// One compute allocation as exposed on the app-api wire.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ComputeAllocationView {
    pub allocation_id: String,
    pub consumer_domain: String,
    pub consumer_ref: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_target: Option<String>,
    pub effective_target: String,
    pub allocation_state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lease_owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lease_expires_at: Option<String>,
    #[serde(with = "sdkwork_utils_rust::serde_int64")]
    pub fencing_generation: i64,
    pub is_current: bool,
    #[serde(with = "sdkwork_utils_rust::serde_int64")]
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
}

impl From<&ComputeAllocation> for ComputeAllocationView {
    fn from(allocation: &ComputeAllocation) -> Self {
        Self {
            allocation_id: allocation.allocation_id.clone(),
            consumer_domain: allocation.consumer_domain.clone(),
            consumer_ref: allocation.consumer_ref.clone(),
            instance_id: allocation.instance_id.clone(),
            node_id: allocation.node_id.clone(),
            requested_target: allocation.requested_target.clone(),
            effective_target: allocation.effective_target.clone(),
            allocation_state: allocation.allocation_state.clone(),
            lease_owner: allocation.lease_owner.clone(),
            lease_expires_at: allocation.lease_expires_at.clone(),
            fencing_generation: allocation.fencing_generation,
            is_current: allocation.is_current,
            version: allocation.version,
            created_at: allocation.created_at.clone(),
            updated_at: allocation.updated_at.clone(),
        }
    }
}

/// One durable runtime task summary correlated to a lifecycle command.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ComputeRuntimeTaskView {
    pub task_id: String,
    pub operation_id: String,
    pub state: &'static str,
    pub operation: &'static str,
    pub instance_id: String,
    pub provider_type: String,
    pub node_id: String,
}

fn task_state_wire(state: RuntimeOperationTaskState) -> &'static str {
    match state {
        RuntimeOperationTaskState::Queued => "queued",
        RuntimeOperationTaskState::Running => "running",
        RuntimeOperationTaskState::Succeeded => "succeeded",
        RuntimeOperationTaskState::Failed => "failed",
        RuntimeOperationTaskState::OutcomeUnknown => "outcome_unknown",
    }
}

fn operation_kind_wire(kind: RuntimeOperationKind) -> &'static str {
    match kind {
        RuntimeOperationKind::Create => "create",
        RuntimeOperationKind::Start => "start",
        RuntimeOperationKind::Stop => "stop",
        RuntimeOperationKind::Restart => "restart",
        RuntimeOperationKind::Delete => "delete",
        RuntimeOperationKind::Inspect => "inspect",
    }
}

impl From<&RuntimeOperationTask> for ComputeRuntimeTaskView {
    fn from(task: &RuntimeOperationTask) -> Self {
        Self {
            task_id: task.task_id.clone(),
            operation_id: task.operation_id.clone(),
            state: task_state_wire(task.state),
            operation: operation_kind_wire(task.request.operation.kind()),
            instance_id: task.request.instance_id.clone(),
            provider_type: task.request.provider_type.clone(),
            node_id: task.request.node_id.clone(),
        }
    }
}

/// Response data for one accepted RunInstances command.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunInstanceResultView {
    pub instance: ComputeInstanceView,
    pub allocation: ComputeAllocationView,
    pub runtime_task: ComputeRuntimeTaskView,
}

/// Response data for one accepted lifecycle command.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InstanceLifecycleResultView {
    pub instance: ComputeInstanceView,
    pub runtime_task: ComputeRuntimeTaskView,
}

/// One compute image catalog entry as exposed on the app-api wire.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ComputeImageView {
    pub image_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    pub image_reference: String,
    pub provider_type: String,
    pub architecture: String,
    pub os_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub status: String,
    pub metadata: serde_json::Value,
    #[serde(with = "sdkwork_utils_rust::serde_int64")]
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
}

impl From<&ComputeImage> for ComputeImageView {
    fn from(image: &ComputeImage) -> Self {
        Self {
            image_id: image.image_id.clone(),
            display_name: image.display_name.clone(),
            image_reference: image.image_reference.clone(),
            provider_type: image.provider_type.clone(),
            architecture: image.architecture.clone(),
            os_type: image.os_type.clone(),
            description: image.description.clone(),
            status: image.status.clone(),
            metadata: image.metadata.clone(),
            version: image.version,
            created_at: image.created_at.clone(),
            updated_at: image.updated_at.clone(),
        }
    }
}

/// One compute instance type (offering) as exposed on the app-api wire.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ComputeOfferingView {
    pub instance_type_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    pub family: String,
    pub architecture: String,
    pub virtualization_type: String,
    pub provider_type: String,
    pub node_kind: String,
    pub vcpu: i32,
    #[serde(with = "sdkwork_utils_rust::serde_int64")]
    pub memory_mb: i64,
    #[serde(with = "sdkwork_utils_rust::serde_int64")]
    pub disk_mb: i64,
    pub gpu_count: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network_performance: Option<String>,
    pub elastic_scaling_supported: bool,
    pub serverless_supported: bool,
    pub assurance_level: String,
    pub unit_basis: String,
    pub status: String,
    #[serde(with = "sdkwork_utils_rust::serde_int64")]
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
}

impl From<&ComputeOffering> for ComputeOfferingView {
    fn from(offering: &ComputeOffering) -> Self {
        Self {
            instance_type_id: offering.offering_id.clone(),
            display_name: offering.display_name.clone(),
            family: offering.family.clone(),
            architecture: offering.architecture.clone(),
            virtualization_type: offering.virtualization_type.clone(),
            provider_type: offering.provider_type.clone(),
            node_kind: offering.node_kind.clone(),
            vcpu: offering.vcpu,
            memory_mb: offering.memory_mb,
            disk_mb: offering.disk_mb,
            gpu_count: offering.gpu_count,
            gpu_type: offering.gpu_type.clone(),
            network_performance: offering.network_performance.clone(),
            elastic_scaling_supported: offering.elastic_scaling_supported,
            serverless_supported: offering.serverless_supported,
            assurance_level: offering.assurance_level.clone(),
            unit_basis: offering.unit_basis.clone(),
            status: offering.status.clone(),
            version: offering.version,
            created_at: offering.created_at.clone(),
            updated_at: offering.updated_at.clone(),
        }
    }
}

/// One resource pool as exposed on the app-api wire.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ComputeResourcePoolView {
    pub pool_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    pub pool_kind: String,
    pub provider_type: String,
    pub region: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub availability_zone: Option<String>,
    pub status: String,
    pub metadata: serde_json::Value,
    #[serde(with = "sdkwork_utils_rust::serde_int64")]
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
}

impl From<&ComputeResourcePool> for ComputeResourcePoolView {
    fn from(pool: &ComputeResourcePool) -> Self {
        Self {
            pool_id: pool.pool_id.clone(),
            display_name: pool.display_name.clone(),
            pool_kind: pool.pool_kind.clone(),
            provider_type: pool.provider_type.clone(),
            region: pool.region.clone(),
            availability_zone: pool.availability_zone.clone(),
            status: pool.status.clone(),
            metadata: pool.metadata.clone(),
            version: pool.version,
            created_at: pool.created_at.clone(),
            updated_at: pool.updated_at.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn list_query_defaults_and_rejects_aliases() {
        let query = InstanceListQuery::default();
        let (page, state) = query.validated().expect("default params");
        assert_eq!(1, page.page);
        assert_eq!(20, page.page_size);
        assert!(state.is_none());

        for alias in [
            "pageSize=5",
            "limit=5",
            "page_no=2",
            "perPage=5",
            "owner=user-1",
            "tenantId=10",
        ] {
            let uri = format!("http://compute.test/instances?{alias}")
                .parse::<axum::http::Uri>()
                .expect("alias uri");
            assert!(
                axum::extract::Query::<InstanceListQuery>::try_from_uri(&uri).is_err(),
                "forbidden alias `{alias}` must be rejected"
            );
        }
    }

    #[test]
    fn lifecycle_body_accepts_string_int64_deadline() {
        let body: InstanceLifecycleBody =
            serde_json::from_str(r#"{"deadlineUnixMs":"1888000000000"}"#)
                .expect("decimal string deadline parses");
        assert_eq!(Some(1_888_000_000_000), body.deadline_unix_ms);

        let numeric: InstanceLifecycleBody =
            serde_json::from_str(r#"{"deadlineUnixMs":1888000000000}"#)
                .expect("legacy numeric deadline parses");
        assert_eq!(Some(1_888_000_000_000), numeric.deadline_unix_ms);

        let absent: InstanceLifecycleBody =
            serde_json::from_str("{}").expect("absent deadline parses");
        assert_eq!(None, absent.deadline_unix_ms);
    }

    #[test]
    fn run_instance_body_rejects_identity_fields() {
        let result = serde_json::from_str::<RunInstanceBody>(
            r#"{"instanceTypeId":"t1","imageId":"img1","tenantId":"10"}"#,
        );
        assert!(result.is_err(), "client-supplied tenant scope must be rejected");
    }
}
