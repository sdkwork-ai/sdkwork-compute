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

The current IAM request context does not resolve Compute project membership.
The HTTP authenticator therefore supplies no project scope, and the user-scoped
handler rejects a project-scoped request. A project-authority adapter must be
added before project-scoped API provisioning is enabled. The VM service host's
`ComputeOperationAuthorizer` uses the service task lookup to resolve the
authoritative operation before runtime mutation.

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
