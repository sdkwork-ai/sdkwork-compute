# SDKWork Compute Module

Compute lease and on-demand allocation domain (REQ-2026-1004 /
ADR-20261004). Single owner of compute nodes, rentable offerings/instances
and consumer allocations. Consumers (agents, sandbox, webserver) persist
only allocation/instance references and integrate through the compute API
and SDK.

## Spec Resolution

1. Read this AGENTS.md.
2. Database authority: `database/contract/schema.yaml` (`0.1.0`); physical
   authority `database/ddl/baseline/postgres/0001_compute_baseline.sql`
   (baseline-plus-migrations, pre-launch consolidation).
3. Global standards: `../sdkwork-specs/README.md`, then task-specific specs
   (`DATABASE_SPEC.md`, `DATABASE_FRAMEWORK_SPEC.md`, `RUST_CODE_SPEC.md`,
   `API_SPEC.md` as applicable).
4. Design: `../sdkwork-agents/docs/architecture/decisions/ADR-20261004-compute-lease-domain.md`.

## Conventions

Runtime-platform family (mirror `sdkwork-sandbox`): TEXT composite keys
(`tenant_id` 1..128, `0` = platform-shared pool), TEXT enum states with
CHECK constraints, optimistic `version`, `TIMESTAMPTZ DEFAULT
CURRENT_TIMESTAMP`, soft delete via `deleted_at`.

## Verification

```bash
pnpm db:validate
pnpm db:materialize:contract
pnpm db:plan
```

## Boundaries

- Compute owns node, offering, instance, and allocation records. SDKWORK VM
  owns runtime provider interfaces, adapters, execution, truthful provider
  capabilities, and runtime observations. The Compute-owned runtime operation
  port is declared by `sdkwork-compute-service`; VM implements that port.
- Runtime execution requests carry Compute-resolved tenant, subject, optional
  project, correlation, task, operation, idempotency, fencing, deadline, node,
  and provider selection context. Adapters must not derive trusted identity
  from raw headers or provider configuration.
- Compute owns optional tenant-wide and project-scoped aggregate resource
  quota policies. Configured quotas are enforced atomically with provisioning;
  absent policies remain unlimited for compatibility. Project identity is
  stored on the Compute instance. Pool-specific quotas require a resource-pool
  model and node binding and are not implemented by these aggregate policies.
- The runtime provider port is an execution contract only. The authenticated
  API assembly exposes Compute-owned provisioning and caller-scoped
  runtime-operation lookup. `sdkwork-compute-service-host` composes PostgreSQL
  persistence, database lifecycle/drift checks, and the database-leased
  Snowflake generator. The standalone gateway owns the Web Framework and
  listener.
- Provision and end-user task lookup resolve an IAM ingress API key plus an
  IAM end-user `Access-Token`, requiring matching tenant identity. The
  service-authorized task query requires the same ingress identity plus an IAM
  `Access-Token` whose subject type is `Service`, with matching tenant. It never
  trusts `X-Tenant-Id`. IAM organization scope is not treated as Compute project
  scope. Project-scoped provisioning fails closed until an authoritative
  project membership adapter is connected.
- The service-authorized
  `/internal/v3/api/compute/runtime-tasks/{taskId}/operations/{operationId}`
  query resolves the exact task under the IAM-resolved service tenant and
  requires `compute.runtime.authorize`. VM must compare the persisted request
  and active state/lease before provider or guest mutation. Do not replace that
  check with caller headers or tenant/subject/project equality, and do not
  connect VM directly to Compute PostgreSQL.
- Guest workload execution additionally requires the service-authorized
  `POST /internal/v3/api/compute/runtime-tasks/{taskId}/operations/{operationId}/authorize-workload`
  command with `compute.workload.authorize`. It verifies the successful Create
  target and the current same-tenant active instance/node before VM may mutate
  the Guest. Package/release authorization remains Deployments-owned and is
  supplied through its delegated artifact contract.
- The current Compute API still does not provide a resource-pool entity,
  desired-versus-observed reconciliation API, or a standalone worker process.
  Do not add lifecycle commands that bypass the durable task lease/fencing
  contract.
- Consumers must not duplicate node/instance state; they persist
  allocation/instance references only.
- Phase status: node/offering/instance/allocation domain, tenant/project quota
  policy and atomic quota enforcement, PostgreSQL
  idempotent writes, atomic capacity-aware provisioning, durable runtime
  operation enqueue/claim/result evidence, worker lease fencing, provider
  execution composition, authenticated provisioning, scoped runtime-task
  lookup, PostgreSQL service-host composition, IAM API assembly, and standalone
  gateway composition are implemented. Resource-pool entities and pool-specific quota
  policy, desired/observed state
  reconciliation, standalone worker process composition, and full public API
  gateway integration remain the next increments (ADR roadmap phases 1-2).
