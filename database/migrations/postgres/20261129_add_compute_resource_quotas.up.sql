-- sdkwork:migration
-- id: 20261129_add_compute_resource_quotas
-- engine: postgres
-- module: compute
-- purpose: Add tenant and project resource quotas and persist instance project ownership
-- reversible: false
-- rollback: forward-fix
-- transactional: true
-- lock: moderate
-- lock_timeout: 2s
-- statement_timeout: 30s
-- rewrite: Backfill project_id from workspace_ref for instances written by the previous provisioning contract
-- replication_wal: Proportional to affected instance rows; monitor replica lag during deployment
-- backfill_plan: Idempotently update only rows with a non-null workspace_ref and missing project_id
-- observability: Record migration duration, lock wait, updated row count, and replica lag
-- cancellation_point: Transaction boundary; timeout rolls back both DDL and backfill
-- recovery_command: Resolve the lock or timeout cause and rerun the canonical Compute database migrate command
-- contract_version: 0.2.0

ALTER TABLE compute_instance
    ADD COLUMN project_id TEXT;

ALTER TABLE compute_instance
    ADD CONSTRAINT ck_compute_instance_project CHECK (
        project_id IS NULL OR char_length(project_id) BETWEEN 1 AND 256
    );

UPDATE compute_instance
SET project_id = workspace_ref
WHERE project_id IS NULL
    AND workspace_ref IS NOT NULL;

CREATE INDEX idx_compute_instance_project_quota
    ON compute_instance (tenant_id, project_id, state)
    WHERE deleted_at IS NULL AND project_id IS NOT NULL;

CREATE TABLE compute_resource_quota (
    tenant_id TEXT NOT NULL,
    scope_type TEXT NOT NULL,
    scope_id TEXT NOT NULL,
    max_instances BIGINT NOT NULL,
    max_vcpu BIGINT NOT NULL,
    max_memory_mb BIGINT NOT NULL,
    max_disk_mb BIGINT NOT NULL,
    version BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_compute_resource_quota PRIMARY KEY (tenant_id, scope_type, scope_id),
    CONSTRAINT ck_compute_resource_quota_tenant CHECK (char_length(tenant_id) BETWEEN 1 AND 128),
    CONSTRAINT ck_compute_resource_quota_scope_type CHECK (scope_type IN ('tenant', 'project')),
    CONSTRAINT ck_compute_resource_quota_scope_id CHECK (
        char_length(scope_id) BETWEEN 1 AND 256
        AND (scope_type <> 'tenant' OR scope_id = tenant_id)
    ),
    CONSTRAINT ck_compute_resource_quota_limits CHECK (
        max_instances >= 0 AND max_vcpu >= 0 AND max_memory_mb >= 0 AND max_disk_mb >= 0
    ),
    CONSTRAINT ck_compute_resource_quota_version CHECK (version >= 0)
);

COMMENT ON TABLE compute_resource_quota IS 'Compute-owned tenant-wide or project-scoped concurrent resource allocation limits';
COMMENT ON COLUMN compute_resource_quota.max_memory_mb IS 'Maximum concurrently reserved memory in mebibytes';
COMMENT ON COLUMN compute_resource_quota.max_disk_mb IS 'Maximum concurrently reserved disk in mebibytes';
