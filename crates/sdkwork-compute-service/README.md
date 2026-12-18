# SDKWORK Compute Service

This crate owns Compute domain models, the repository port, service use cases,
and the runtime execution provider port consumed by SDKWORK VM. Compute remains
the authority for node, offering, instance, and allocation records. VM owns
provider implementations and runtime execution.

## Runtime Provider Contract

`RuntimeOperationProvider` is the Compute-owned Rust integration contract for
one already-authorized operation. Requests identify the selected provider and
Compute node, carry tenant/subject/project and correlation context, and include
stable task/operation/idempotency identifiers, a fencing generation, and an
absolute deadline. Providers return normalized observations and sanitized
failure classes. An ambiguous outcome must be reconciled by inspecting provider
state before a side-effecting retry.

The adapter must reject capabilities it does not implement. In particular,
provider-specific limitations such as disk management must be reported as
unsupported instead of silently ignored. Provider credentials and untrusted
provider error text must not appear in observations or logs.

## Atomic Provisioning

`ComputeService::provision` is the Compute-owned admission path for a new
runtime instance. It validates tenant/subject/resource context, selects an
active node matching provider kind, region, and assurance, checks node unit
and aggregate vCPU/memory/disk capacity, and creates the `provisioning`
instance, `allocating` allocation, and queued runtime Create task as one
repository operation. Replaying the same operation and idempotency identity
returns the existing three records. A current allocation for another
operation is rejected and no eligible node returns `NoCapacity`.

The PostgreSQL repository locks candidate node rows before counting reserved
instance capacity, so concurrent provisioning requests cannot oversell a node
when they use this path. Candidate nodes and capacity accounting are bound to
the request's verified tenant: a tenant-scoped provisioning request never
borrows a platform-shared tenant `0` node. Docker Create requests reserve disk
capacity in Compute while leaving the runtime provider `disk_bytes` unset,
because Docker does not implement disk provisioning through this port.

The authenticated internal HTTP router exposes provisioning at
`POST /internal/v3/api/compute/provision` and scoped task lookup at
`GET /internal/v3/api/compute/runtime-operations/{operationId}`. The process
host must inject `ComputeRequestAuthenticator`, which resolves the caller's
tenant, subject, and project from the platform IAM boundary. The route checks
that scope against the request body and maps capacity, idempotency, and
provisioning conflicts to the SDKWORK problem envelope. The legacy
`X-Tenant-Id` CRUD router remains diagnostic-only.

VM Guest workload authorization uses the service-only command
`POST /internal/v3/api/compute/runtime-tasks/{taskId}/operations/{operationId}/authorize-workload`.
It checks the subject and optional project against the successful Create
context, validates the Create observation against the requested provider
target, then verifies that the same-tenant Compute instance remains active on
the selected node and that the authorization deadline is still valid. The
command returns only an accepted result and does not expose instance details.

## Durable Runtime Operation Worker

`ComputeService::enqueue_runtime_operation` validates the trusted Compute
context and durably reserves one immutable provider request by tenant-scoped
operation and idempotency identities. The repository returns the stored task
for exact retries and rejects identity reuse with different request content.

`RuntimeOperationWorker::run_once` atomically claims one queued task, releases
the transaction before calling the provider, and commits an observation or
sanitized failure only with its current worker identity, lease generation and
unexpired lease. Provider calls are bounded by the finite task lease. A
provider-reported ambiguous result or an expired worker lease becomes
`outcome_unknown` and is never automatically replayed. Operator/provider
reconciliation must establish current runtime state before resubmitting a new
operation.

The task result maps to one of five persisted states: `queued`, `running`,
`succeeded`, `failed`, or `outcome_unknown`. Provider failures persist a bounded
error code and, for unsupported capabilities, the operation kind. Raw provider
messages, credentials, and host diagnostics are not part of task evidence. Exact
retries return the original task, while reuse of an operation or idempotency
identity with different content maps to an idempotency conflict. Malformed
trusted context is rejected as an invalid operation. Invalid persisted task
data and ID-provider or database failures remain internal repository failures
and must not be exposed as caller validation errors.

The PostgreSQL implementation is `sdkwork-compute-repository-sqlx` and owns
`compute_runtime_operation_task` in the Compute schema. It persists the
immutable authorized request, tenant-scoped operation and idempotency keys,
worker identity/generation, finite lease, attempts, observation, and sanitized
failure code. SQL claims use `FOR UPDATE SKIP LOCKED`, and terminal writes use
worker/generation/unexpired-lease compare-and-set. Production composition must
inject the approved SDKWORK ID provider when constructing `PgComputeRepository`.

The worker converges the Compute instance and current allocation lifecycle
state in the same transaction as its task result. It does not yet persist a
separate desired-versus-observed state model. Resource-pool quota policy and
standalone worker process composition remain future Compute work.

The existing internal HTTP router still uses raw tenant headers and placeholder
trace ids, so it remains scaffolding. Consumer lifecycle commands require
framework-resolved authorization and task/result API composition before they
can be exposed.

Focused verification:

```bash
cargo test -p sdkwork-compute-service --lib --tests
cargo check -p sdkwork-compute-repository-sqlx
```
