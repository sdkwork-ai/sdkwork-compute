# Compute Resource Quota Migration

- ID: `MIG-2026-1129`
- Owner: `sdkwork-runtime-platform`
- Status: `proposed`
- Requirement: `REQ-2026-1004`
- Type: `database`
- Strategy: `cutover`
- Contract: `0.2.0`

## Scope

The migration adds tenant-wide and project-scoped concurrent limits for
instance count, vCPU, memory in mebibytes, and disk in mebibytes. It adds
`compute_instance.project_id` and backfills values written to `workspace_ref`
by the prior provisioning implementation. The additive provisioning response
includes `projectId` on the Compute instance.

Producers are `sdkwork-compute-service` and
`sdkwork-compute-repository-sqlx`. Consumers are the authenticated Compute
provisioning route and internal runtime clients that read the Compute instance
projection. Compute still owns the durable instance, allocation, quota, and
runtime-task records. This migration does not define resource pools or pool
membership.

Quota setup is currently available through the injected Compute service
composition API. No tenant-facing quota administration route is exposed until
an IAM-backed administrative authorization contract is available.

## Compatibility

The migration is additive and retains `workspace_ref`. Existing project values
are copied before the new code starts writing `project_id`. Application
compatibility is supported from Compute `0.1.x` to `0.2.0` before any quota
policy is configured. After quota policies are configured, an older application
that does not enforce quotas is not a supported rollback target. Recovery is a
forward fix that preserves the quota records and enforcement.

## Rollback

The migration has no `.down.sql`. Removing `project_id` would discard the
canonical project association and removing `compute_resource_quota` would lose
operator policy. A deployment failure is recovered by fixing forward. Do not
activate quota policies until the Compute `0.2.0` enforcement path is deployed.

## Verification

- `cargo test -p sdkwork-compute-service --lib`
- `cargo test -p sdkwork-compute-repository-sqlx`
- Run ignored PostgreSQL tests with `SDKWORK_COMPUTE_TEST_DATABASE_URL` against
  an isolated PostgreSQL database.
- `pnpm db:validate`
- `pnpm db:drift:check` before release.
