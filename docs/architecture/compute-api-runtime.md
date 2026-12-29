# Compute API Runtime

## Ownership

SDKWORK Compute is authoritative for resource pools, nodes, offerings, quotas,
instances, allocations, scheduling decisions, desired/observed Compute state,
and durable lifecycle tasks. VM owns provider adapters, node and guest access,
runtime capability evidence, provider observations, and guest workload execution
evidence. VM does not create Compute instances, allocations, or lifecycle tasks.

SDKWORK Deployments owns App identity, release targets, deployment intent, and
rollout state. A VM workload operation executes an immutable Deployments release
inside an instance selected and authorized by Compute. It does not create or
own the Deployments rollout.

The request path is Deployments release selection, Compute quota and placement
authorization with a durable lifecycle task, VM provider or guest execution,
then Compute observation commit through its task lease and fencing conditions.
Each repository commits only through its public contract.

## Compute API Composition

`sdkwork-compute-service-host` constructs the PostgreSQL-backed Compute service,
uses a database-leased Snowflake node, applies the configured database lifecycle,
and rejects schema drift before exposing the graph. It does not own an HTTP
listener. `sdkwork-api-compute-assembly` pairs the authenticated Compute routes
with the IAM resolver and complete route manifest. The standalone gateway owns
the Web Framework pipeline, process routes, listener, and graceful shutdown.

The internal HTTP surface exposes authenticated provisioning, end-user
runtime-operation lookup, and service-authorized task lookup. An IAM ingress
API key authenticates the service caller and is checked against the Compute
route permissions. An IAM `Access-Token` independently resolves the caller
tenant and subject. The tenant identities must match. `X-Tenant-Id` is not an
identity source.

The app-api surface (`/app/v3/api/compute/*`, `sdkwork-routes-compute-app-api`)
is the dual-token cloud resource API for signed-in principals. It follows the
AWS-style resource model while keeping Compute's durable task boundary:

- `GET`/`POST /instances` and `GET /instances/{instanceId}` — describe and
  launch (RunInstances) caller-owned instances. Tenant, caller, and any
  resolved project scope come from the verified principal; the request body
  never carries identity fields. `POST` requires an `Idempotency-Key` header
  and returns the launched instance, allocation reservation, and durable
  Create task.
- `POST /instances/{instanceId}/start|stop|reboot|terminate` — idempotent
  lifecycle commands. The service validates the lifecycle state machine and
  optimistic version, persists a provider operation task, and moves the
  instance into its transitional state atomically. Termination honors
  `termination_protection`.
- `GET /instance_types`, `GET /instance_types/{instanceTypeId}` — the tenant
  instance type catalog (offering family, architecture, virtualization type,
  provider type, vCPU/memory/disk, GPU, network performance, scaling flags).
- `GET /images`, `GET /images/{imageId}` — digest-pinned provider images
  compatible with the selected instance type.
- `GET /resource_pools`, `GET /resource_pools/{resourcePoolId}` — logical
  capacity boundaries per provider family, region, and availability zone.
- `GET /runtime_operations/{operationId}` — caller-scoped durable operation
  status for polling a launch or lifecycle command.

The tenant catalog is read-only on the app-api surface; catalog writes
(instance types, images, resource pools, quota policies) are operator actions
performed through the service layer or internal automation. Every app-api
collection uses standard offset pagination (`page`, `page_size`; default 20,
max 200) with exact `totalItems`. All 64-bit wire fields are decimal strings.

The task authorization query is narrower than the end-user routes. It requires
an IAM ingress API key plus an IAM `Access-Token` whose resolved subject type is
`Service`, and both credentials must resolve to the same tenant. End-user
credentials cannot call this cross-service task query.

VM service hosts query a Compute task through
`GET /internal/v3/api/compute/runtime-tasks/{taskId}/operations/{operationId}`.
The request carries `X-SDKWork-Ingress-Token` and an IAM service-principal
`Access-Token` whose resolved subject type must be `Service`. Both credentials
must resolve to the same tenant, which scopes task and operation lookup,
and the ingress principal must have `compute.runtime.authorize`. Compute
returns the standard `SdkWorkApiResponse` envelope with the exact persisted
`RuntimeOperationTask`, including its original request, tenant, task and
operation IDs, state, observation/failure, task lease generation, worker ID,
attempt count, and lease expiry. A mismatched task ID is returned as not found.
The original end-user credential is not required for this service query. VM
must compare the persisted request and task state/lease before mutation and
must not connect directly to Compute PostgreSQL.

Before VM executes a Guest workload, it calls the service-authorized command
`POST /internal/v3/api/compute/runtime-tasks/{taskId}/operations/{operationId}/authorize-workload`
with the instance ID, selected node, provider type, provider instance ID,
subject, optional project, fencing generation, and a finite deadline. The IAM
service principal must have `compute.workload.authorize`. Compute verifies the
subject/project against the persisted Create context, checks that the exact
task is a successful Create operation, validates its provider observation
against the target, and confirms that the same-tenant instance is currently
active on that node. A mismatch, inactive instance, or expired deadline returns
a `403 ProblemDetail`. Success returns only `data.accepted: true`, not Compute
instance data. Deployments remains authoritative for release and package
authorization through the delegated artifact contract.

The current IAM request context does not resolve Compute project membership.
The HTTP authenticator therefore supplies no project scope, and the user-scoped
handler rejects a project-scoped request. The app-api context injector likewise
projects only verified tenant and caller identity; it never derives project
scope from a client header or body. A project-authority adapter must be added
before project-scoped API provisioning is enabled. The VM service host's
`ComputeOperationAuthorizer` uses the service task lookup to resolve the
authoritative operation before runtime mutation.

## Cloud Resource Model (contract 0.3.0)

Compute owns the cloud resource catalog and lifecycle vocabulary in the
`compute_*` schema:

- `compute_resource_pool` — tenant-scoped logical capacity boundary keyed by
  provider type, region, optional availability zone, and pool kind.
- `compute_image` — immutable image catalog entry with a digest-pinned
  `image_reference`, provider type, architecture, and OS type.
- `compute_offering` — instance type / SKU with family, architecture,
  virtualization type, provider type, node kind, GPU count/type, network
  performance, scaling flags, and `unit_basis`.
- `compute_node` — capacity node bound to an optional pool, region, availability
  zone, architecture, and GPU capacity.
- `compute_instance` — cloud lifecycle states
  `pending | running | stopping | stopped | shutting_down | terminated | failed`
  with `state_reason`, `termination_protection`, tags, image/offering/provider
  references, availability zone, architecture, and launch/stop/termination
  timestamps.
- `compute_resource_quota` — tenant-wide or project-scoped aggregate limits
  including `max_gpu_count`. Quota and capacity checks are enforced atomically
  in the same provisioning transaction that reserves the instance/allocation.

Launching (`POST /app/v3/api/compute/instances`) resolves the active offering
and image, derives deterministic resource IDs from `(tenant_id, idempotency_key)`
so retries replay the same instance/allocation/task, and enqueues the durable
Create operation executed by the VM-backed runtime worker. Start/Stop/Reboot/
Terminate commands follow the same persistent task and lease/fencing contract;
the provider observation committed by the worker is what moves the instance to
its final state (`running`, `stopped`, `terminated`, or `failed`).

Commerce integration remains on the order/payment side: offering
`unit_basis` and metering-ready instance timestamps are the Compute-owned
inputs. Compute does not persist orders, payments, or invoices; the order
module owns purchase flows and may reference Compute offering/instance
identifiers through its own contract.

## Consumer Binding

Consumers persist references to Compute records and never duplicate Compute
instance state:

- `sdkwork-sandbox` `sandbox_instance` carries an optional
  `compute_instance_id` (nullable, bounded reference) exposed through the
  sandbox app-api/internal-api request and view as `computeInstanceId`. The
  migration `0004_sandbox_instance_compute_binding` is additive and leaves
  pre-existing rows unbound.
- Consumers launch instances through the Compute app-api (`RunInstances`,
  lifecycle commands) or the internal provisioning route and keep only the
  returned `instanceId` / `allocationId` reference.
- VM executes the persisted `RuntimeOperationRequest` through its provider
  port after re-checking the Compute task lookup and workload authorization;
  it never reads or writes Compute PostgreSQL tables.

## Database Lifecycle

Normal startup initializes lifecycle bookkeeping, honors
`SDKWORK_DATABASE_AUTO_MIGRATE` and the Compute database manifest, and fails
closed on error-level drift. `sdkwork-api-compute-standalone-gateway db-migrate`
is the explicit forward-migration entrypoint. Operators can also use the
repository `pnpm db:migrate` command. The Compute authoritative database uses
PostgreSQL and the canonical `database/` assets.

The Compute repository currently consumes SQLx 0.8 while the SDKWORK database
pool runtime uses SQLx 0.9, so the service host opens the repository's
PostgreSQL pool from the same `DatabaseConfig` URL while retaining the
process-shared database pool for lifecycle and Snowflake node allocation.

## Runtime Worker

`sdkwork-compute-runtime-worker` claims Compute-owned durable tasks through the
existing worker lease. It sends the unchanged persisted
`RuntimeOperationRequest` to VM's authenticated
`POST /internal/v3/api/vm/runtime/operations:execute` endpoint. Compute commits
the returned observation or failure only through its existing lease-generation
and expiry compare-and-set.

Worker startup fails closed unless `SDKWORK_COMPUTE_VM_SERVICE_URL`,
`SDKWORK_COMPUTE_VM_TENANT_CREDENTIALS_FILE`, and
`SDKWORK_COMPUTE_RUNTIME_WORKER_ID` are configured. The service URL is an
HTTP(S) origin. The worker appends the canonical VM path. The mounted JSON
credential file maps Compute tenant IDs to `ingressToken` and
`serviceAccessToken` strings.

```json
{
  "tenants": {
    "tenant-id": {
      "ingressToken": "mounted IAM ingress credential",
      "serviceAccessToken": "mounted IAM service-account access token"
    }
  }
}
```

At startup the worker resolves every pair through IAM audience `sdkwork-vm`,
requires the ingress principal to be an API key and the access-token subject
type to be `Service`, and checks both tenant IDs against the map key. Missing
or mismatched configuration prevents startup before any Compute task is
claimed. The ingress identity must have VM permission `vm.runtime.execute`.
Credentials are not read from task payloads or logged. Mount token files with
restricted permissions and restart the worker when rotating credentials.
`SDKWORK_COMPUTE_RUNTIME_WORKER_POLL_INTERVAL_MS` controls idle polling and
defaults to 250 ms, with a supported range from 10 to 60000 ms.

The worker never claims a task in VM. It sends the original task ID, operation
ID, tenant, subject, project, node, instance, provider, idempotency key, deadline,
and fencing generation. Connect failures before dispatch may retry the exact
request at most twice with short backoff, while an explicit VM `50301` reports a
safe pre-execution provider-unavailable result and may also retry. The original
deadline bounds these attempts. Timeout after dispatch, malformed success
response, unclassified 5xx, or VM `40902` maps to `OutcomeUnknown`. No request
is retried after an ambiguous response. The existing Compute worker stores
unknown outcomes for reconciliation and stale worker claims cannot commit after
lease expiry.

The service-account access token must resolve in IAM to the same tenant as the
ingress key and must have VM runtime execution permission. VM's task authorizer
must query Compute's service-authorized task endpoint and compare the persisted
request and active lease before provider mutation. Deployments does not claim
or own this Compute worker task.
