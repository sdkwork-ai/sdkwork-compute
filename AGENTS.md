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
- The runtime provider port is an execution contract only. The current
  authenticated internal route exposes Compute-owned provisioning and
  tenant-scoped runtime-operation lookup through an injected
  `ComputeRequestAuthenticator`. It does not yet provide a resource-pool
  entity, a separate desired-versus-observed model, or a standalone worker
  process composition. Do not add lifecycle commands that bypass the
  authenticated route or the durable task lease/fencing contract.
- Consumers must not duplicate node/instance state; they persist
  allocation/instance references only.
- Phase status: node/offering/instance/allocation domain, tenant/project quota
  policy and atomic quota enforcement, PostgreSQL
  idempotent writes, atomic capacity-aware provisioning, durable runtime
  operation enqueue/claim/result evidence, worker lease fencing, provider
  execution composition, authenticated provisioning, and scoped runtime-task
  lookup are implemented. Resource-pool entities and pool-specific quota
  policy, desired/observed state
  reconciliation, standalone worker process composition, and full public API
  gateway integration remain the next increments (ADR roadmap phases 1-2).
