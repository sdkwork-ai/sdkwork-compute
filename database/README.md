# SDKWork Compute Database

Owner: `sdkwork-runtime-platform`

Canonical contract: `database/contract/schema.yaml` (`0.3.0`)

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
compute_resource_pool (logical capacity boundary per provider/region/zone)
compute_image (digest-pinned provider image catalog)
```

Consumers (agents, sandbox, webserver) persist only allocation/instance
references; node and instance state lives here.

## Initialization state

This module is in **initialization state** for greenfield deployments:

1. **Baseline** — `database/ddl/baseline/{engine}/0001_compute_baseline.sql` contains the full DDL snapshot.
2. **Migrations** - `database/migrations/{engine}/` carries 3 ordered incremental migration(s); the committed baseline plus these migrations replay to the current contract.
3. **Drift** — run `pnpm db:drift:check` before release.


## Engine And Lifecycle

PostgreSQL only. `baseline-plus-migrations`: the consolidated baseline holds
the current end state, and the ordered migration set (`20261129` quotas,
`20261130` reference indexes, `20261229` cloud resource model) is the upgrade
path for databases provisioned earlier. The current contract is the 8-table
`0.3.0` schema (adding `compute_resource_pool` and `compute_image`, expanded
catalog/lifecycle columns, and `max_gpu_count`).
`autoMigrate` is disabled; release workflows run `db:migrate` explicitly.

## Verification

```bash
pnpm db:validate
pnpm db:materialize:contract
pnpm db:plan
```

## Commands

```bash
pnpm run db:validate
pnpm run db:materialize:contract
pnpm run db:plan
pnpm run db:init
pnpm run db:migrate
pnpm run db:seed
pnpm run db:status
pnpm run db:drift:check
```
