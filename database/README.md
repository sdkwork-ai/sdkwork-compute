# SDKWork Compute Database

Owner: `sdkwork-runtime-platform`

Canonical contract: `database/contract/schema.yaml` (`0.2.0`)

Physical authority: `database/ddl/baseline/postgres/0001_compute_baseline.sql`

## Scope

Compute lease and on-demand allocation domain (REQ-2026-1004 /
ADR-20261004):

```text
compute_node (inventory) -- hosts compute_instance (rented units)
compute_offering (SKU)        |
compute_allocation (consumer binding: agents / sandbox / webserver)
compute_resource_quota (tenant-wide and project-scoped resource limits)
compute_runtime_operation_task (Compute-owned provider command, lease, and observation)
```

Consumers (agents, sandbox, webserver) persist only allocation/instance
references; node and instance state lives here.

## Initialization state

The module uses `baselineStrategy: baseline-plus-migrations`:

1. **Baseline** — `database/ddl/baseline/postgres/0001_compute_baseline.sql` is the
   authoritative greenfield DDL snapshot for the original 5-table schema.
2. **Migrations** — `database/migrations/postgres/` carries ordered
   post-baseline changes for already-initialized environments, including the
   20261129 tenant/project quota and instance-project migration. `autoMigrate`
   is disabled; release workflows run `pnpm db:migrate` explicitly.
3. **Drift** — run `pnpm db:drift:check` before release.

## Engine And Lifecycle

PostgreSQL only. `baseline-plus-migrations`: the immutable `0.1.0` baseline
holds the original 5-table schema, and the ordered migration set produces the
current 6-table `0.2.0` contract.
`autoMigrate` is disabled; release workflows run `db:migrate` explicitly.

## Verification

```bash
pnpm db:validate
pnpm db:materialize:contract
pnpm db:plan
```
