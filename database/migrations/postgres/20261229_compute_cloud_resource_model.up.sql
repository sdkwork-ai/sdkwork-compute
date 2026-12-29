-- sdkwork:migration
-- id: 20261229_compute_cloud_resource_model
-- engine: postgres
-- module: compute
-- purpose: Align compute catalog, lifecycle, and multi-tenant allocation with cloud industry resource models
-- reversible: false
-- rollback: forward-fix
-- transactional: true
-- lock: moderate
-- lock_timeout: 5s
-- statement_timeout: 60s
-- rewrite: Rewrites instance state values into the canonical cloud lifecycle vocabulary and adds nullable descriptor columns
-- replication_wal: Proportional to affected instance, offering, node, and quota rows; monitor replica lag during deployment
-- backfill_plan: In-place deterministic state mapping for existing instance rows; new descriptor columns use safe defaults
-- observability: Record migration duration, lock wait, rewritten row count, and replica lag
-- cancellation_point: Transaction boundary; timeout rolls back both DDL and state normalization
-- recovery_command: Resolve the lock or timeout cause and rerun the canonical Compute database migrate command
-- contract_version: 0.3.0

CREATE TABLE compute_resource_pool (
    tenant_id TEXT NOT NULL,
    pool_id TEXT NOT NULL,
    display_name TEXT,
    pool_kind TEXT NOT NULL,
    provider_type TEXT NOT NULL,
    region TEXT NOT NULL,
    availability_zone TEXT,
    status TEXT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::JSONB,
    version BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    deleted_at TIMESTAMPTZ,
    CONSTRAINT pk_compute_resource_pool PRIMARY KEY (tenant_id, pool_id),
    CONSTRAINT ck_compute_resource_pool_tenant CHECK (char_length(tenant_id) BETWEEN 1 AND 128),
    CONSTRAINT ck_compute_resource_pool_id CHECK (char_length(pool_id) BETWEEN 1 AND 128),
    CONSTRAINT ck_compute_resource_pool_kind CHECK (
        pool_kind IN ('docker', 'micro_vm_pool', 'bare_metal', 'cloud_pool')
    ),
    CONSTRAINT ck_compute_resource_pool_provider CHECK (char_length(provider_type) BETWEEN 1 AND 64),
    CONSTRAINT ck_compute_resource_pool_region CHECK (char_length(region) BETWEEN 1 AND 64),
    CONSTRAINT ck_compute_resource_pool_zone CHECK (
        availability_zone IS NULL OR char_length(availability_zone) BETWEEN 1 AND 64
    ),
    CONSTRAINT ck_compute_resource_pool_status CHECK (status IN ('active', 'draining', 'disabled')),
    CONSTRAINT ck_compute_resource_pool_metadata CHECK (jsonb_typeof(metadata) = 'object'),
    CONSTRAINT ck_compute_resource_pool_version CHECK (version >= 0)
);

COMMENT ON TABLE compute_resource_pool IS 'Compute resource pool: tenant-scoped placement and capacity boundary for one provider family and region/zone';
COMMENT ON COLUMN compute_resource_pool.pool_kind IS 'Pool node technology: docker, micro_vm_pool, bare_metal, cloud_pool';
COMMENT ON COLUMN compute_resource_pool.provider_type IS 'Runtime provider family bound to nodes in this pool';

CREATE INDEX idx_compute_resource_pool_list
    ON compute_resource_pool (tenant_id, status, pool_kind, pool_id)
    WHERE deleted_at IS NULL;

CREATE TABLE compute_image (
    tenant_id TEXT NOT NULL,
    image_id TEXT NOT NULL,
    display_name TEXT,
    image_reference TEXT NOT NULL,
    provider_type TEXT NOT NULL,
    architecture TEXT NOT NULL,
    os_type TEXT NOT NULL,
    description TEXT,
    status TEXT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::JSONB,
    version BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    deleted_at TIMESTAMPTZ,
    CONSTRAINT pk_compute_image PRIMARY KEY (tenant_id, image_id),
    CONSTRAINT ck_compute_image_tenant CHECK (char_length(tenant_id) BETWEEN 1 AND 128),
    CONSTRAINT ck_compute_image_id CHECK (char_length(image_id) BETWEEN 1 AND 128),
    CONSTRAINT ck_compute_image_reference CHECK (
        char_length(image_reference) BETWEEN 1 AND 512
        AND image_reference ~ '@sha256:[0-9a-f]{64}$'
    ),
    CONSTRAINT ck_compute_image_provider CHECK (char_length(provider_type) BETWEEN 1 AND 64),
    CONSTRAINT ck_compute_image_architecture CHECK (architecture IN ('x86_64', 'arm64')),
    CONSTRAINT ck_compute_image_os CHECK (os_type IN ('linux', 'windows', 'other')),
    CONSTRAINT ck_compute_image_status CHECK (status IN ('active', 'deprecated', 'retired')),
    CONSTRAINT ck_compute_image_metadata CHECK (jsonb_typeof(metadata) = 'object'),
    CONSTRAINT ck_compute_image_version CHECK (version >= 0)
);

COMMENT ON TABLE compute_image IS 'Compute image catalog: immutable provider image references available to tenant launch plans';
COMMENT ON COLUMN compute_image.image_reference IS 'Digest-pinned provider image reference ending in @sha256:<64 hex>';

CREATE INDEX idx_compute_image_list
    ON compute_image (tenant_id, status, provider_type, architecture, image_id)
    WHERE deleted_at IS NULL;

ALTER TABLE compute_offering
    ADD COLUMN family TEXT NOT NULL DEFAULT 'standard',
    ADD COLUMN architecture TEXT NOT NULL DEFAULT 'x86_64',
    ADD COLUMN virtualization_type TEXT NOT NULL DEFAULT 'container',
    ADD COLUMN provider_type TEXT NOT NULL DEFAULT 'docker',
    ADD COLUMN node_kind TEXT NOT NULL DEFAULT 'docker',
    ADD COLUMN gpu_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN gpu_type TEXT,
    ADD COLUMN network_performance TEXT,
    ADD COLUMN elastic_scaling_supported BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN serverless_supported BOOLEAN NOT NULL DEFAULT FALSE,
    ADD CONSTRAINT ck_compute_offering_family CHECK (char_length(family) BETWEEN 1 AND 64),
    ADD CONSTRAINT ck_compute_offering_architecture CHECK (architecture IN ('x86_64', 'arm64')),
    ADD CONSTRAINT ck_compute_offering_virtualization CHECK (
        virtualization_type IN ('container', 'micro_vm', 'kvm', 'bare_metal', 'serverless')
    ),
    ADD CONSTRAINT ck_compute_offering_provider CHECK (char_length(provider_type) BETWEEN 1 AND 64),
    ADD CONSTRAINT ck_compute_offering_node_kind CHECK (
        node_kind IN ('docker', 'micro_vm_pool', 'bare_metal', 'cloud_pool')
    ),
    ADD CONSTRAINT ck_compute_offering_gpu CHECK (
        gpu_count BETWEEN 0 AND 8
        AND (gpu_count = 0 OR (gpu_type IS NOT NULL AND char_length(gpu_type) BETWEEN 1 AND 64))
    ),
    ADD CONSTRAINT ck_compute_offering_network CHECK (
        network_performance IS NULL OR char_length(network_performance) BETWEEN 1 AND 64
    );

ALTER TABLE compute_offering
    DROP CONSTRAINT IF EXISTS ck_compute_offering_unit_basis;

ALTER TABLE compute_offering
    ADD CONSTRAINT ck_compute_offering_unit_basis CHECK (
        unit_basis IN ('per_second', 'per_hour', 'per_day', 'per_request')
    );

CREATE INDEX idx_compute_offering_catalog
    ON compute_offering (tenant_id, status, virtualization_type, architecture, compute_offering_id)
    WHERE deleted_at IS NULL;

ALTER TABLE compute_node
    ADD COLUMN pool_id TEXT,
    ADD COLUMN availability_zone TEXT,
    ADD COLUMN architecture TEXT NOT NULL DEFAULT 'x86_64',
    ADD COLUMN gpu_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN gpu_type TEXT,
    ADD CONSTRAINT ck_compute_node_pool CHECK (
        pool_id IS NULL OR char_length(pool_id) BETWEEN 1 AND 128
    ),
    ADD CONSTRAINT ck_compute_node_zone CHECK (
        availability_zone IS NULL OR char_length(availability_zone) BETWEEN 1 AND 64
    ),
    ADD CONSTRAINT ck_compute_node_architecture CHECK (architecture IN ('x86_64', 'arm64')),
    ADD CONSTRAINT ck_compute_node_gpu CHECK (
        gpu_count BETWEEN 0 AND 8
        AND (gpu_count = 0 OR (gpu_type IS NOT NULL AND char_length(gpu_type) BETWEEN 1 AND 64))
    );

ALTER TABLE compute_node
    ADD CONSTRAINT fk_compute_node_pool FOREIGN KEY (tenant_id, pool_id)
        REFERENCES compute_resource_pool (tenant_id, pool_id);

CREATE INDEX idx_compute_node_pool
    ON compute_node (tenant_id, pool_id)
    WHERE pool_id IS NOT NULL AND deleted_at IS NULL;

CREATE INDEX idx_compute_node_placement
    ON compute_node (tenant_id, node_kind, status, availability_zone, architecture, max_units DESC, compute_node_id)
    WHERE deleted_at IS NULL;

ALTER TABLE compute_instance
    ADD COLUMN availability_zone TEXT,
    ADD COLUMN architecture TEXT NOT NULL DEFAULT 'x86_64',
    ADD COLUMN image_id TEXT,
    ADD COLUMN provider_instance_id TEXT,
    ADD COLUMN provider_type TEXT NOT NULL DEFAULT 'docker',
    ADD COLUMN gpu_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN gpu_type TEXT,
    ADD COLUMN state_reason TEXT,
    ADD COLUMN termination_protection BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN tags JSONB NOT NULL DEFAULT '{}'::JSONB,
    ADD COLUMN launched_at TIMESTAMPTZ,
    ADD COLUMN stopped_at TIMESTAMPTZ,
    ADD COLUMN terminated_at TIMESTAMPTZ,
    ADD CONSTRAINT ck_compute_instance_zone CHECK (
        availability_zone IS NULL OR char_length(availability_zone) BETWEEN 1 AND 64
    ),
    ADD CONSTRAINT ck_compute_instance_architecture CHECK (architecture IN ('x86_64', 'arm64')),
    ADD CONSTRAINT ck_compute_instance_image CHECK (
        image_id IS NULL OR char_length(image_id) BETWEEN 1 AND 128
    ),
    ADD CONSTRAINT ck_compute_instance_provider_id CHECK (
        provider_instance_id IS NULL OR char_length(provider_instance_id) BETWEEN 1 AND 256
    ),
    ADD CONSTRAINT ck_compute_instance_provider_type CHECK (char_length(provider_type) BETWEEN 1 AND 64),
    ADD CONSTRAINT ck_compute_instance_gpu CHECK (
        gpu_count BETWEEN 0 AND 8
        AND (gpu_count = 0 OR (gpu_type IS NOT NULL AND char_length(gpu_type) BETWEEN 1 AND 64))
    ),
    ADD CONSTRAINT ck_compute_instance_state_reason CHECK (
        state_reason IS NULL OR char_length(state_reason) BETWEEN 1 AND 256
    ),
    ADD CONSTRAINT ck_compute_instance_tags CHECK (jsonb_typeof(tags) = 'object');

ALTER TABLE compute_instance
    DROP CONSTRAINT IF EXISTS ck_compute_instance_state;

UPDATE compute_instance
SET state = CASE state
    WHEN 'requested' THEN 'pending'
    WHEN 'provisioning' THEN 'pending'
    WHEN 'active' THEN 'running'
    WHEN 'suspended' THEN 'stopped'
    WHEN 'terminating' THEN 'shutting_down'
    ELSE state
END;

UPDATE compute_instance
SET launched_at = updated_at
WHERE state = 'running' AND launched_at IS NULL;

ALTER TABLE compute_instance
    ADD CONSTRAINT ck_compute_instance_state CHECK (
        state IN ('pending', 'running', 'stopping', 'stopped', 'shutting_down', 'terminated', 'failed')
    );

CREATE INDEX idx_compute_instance_zone_state
    ON compute_instance (tenant_id, availability_zone, state, compute_instance_id)
    WHERE deleted_at IS NULL;

CREATE INDEX idx_compute_instance_image
    ON compute_instance (tenant_id, image_id)
    WHERE image_id IS NOT NULL;

ALTER TABLE compute_resource_quota
    ADD COLUMN max_gpu_count BIGINT NOT NULL DEFAULT 0,
    ADD CONSTRAINT ck_compute_resource_quota_gpu CHECK (max_gpu_count >= 0);

COMMENT ON COLUMN compute_resource_quota.max_gpu_count IS 'Maximum concurrently reserved accelerator count';
