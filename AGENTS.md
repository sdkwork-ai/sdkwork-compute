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

<!-- SDKWORK-TENANT-IDENTITY-STANDARD: v1 -->
## Tenant Identity Is Server-Resolved (API_SPEC §10, FRONTEND_SPEC §6)

The caller's tenant and organization are resolved by the server from the verified credential.
A client does not choose them.

- A client MUST NOT supply `tenantId`, `organizationId`, `tenant_id`, `organization_id`,
  `X-Tenant-Id`, or an equivalent value to identify **the caller's own** tenant or organization.
  Ordinary business traffic is authenticated by `Authorization` and `Access-Token` alone; the
  server resolves ambient scope from those credentials. Passing the caller's own tenant id is a
  defect even when the server would verify it, because it creates a second tenant authority that
  disagrees across surfaces — a desktop WebView and a browser tab hold separate token stores — and
  then fails closed for reasons unrelated to the request.
- A client MUST NOT decode a JWT to obtain `tenant_id`, `organization_id`, `user_id`, or any
  authorization-bearing claim and send it as request context. A tenant value the server
  *projected* into a session response MAY be read for display, but it is not a credential.
- The only permitted client-supplied tenant and organization ids are **target** ids of an
  administration operation: tenant or organization CRUD, cross-tenant membership, installation or
  application provisioning, or an organization-scoped business resource the caller is explicitly
  authorized to act in. Those operations are `backend-admin` or platform scoped, declare a
  platform/cross-tenant permission, and are verified server-side; a caller lacking the permission
  is rejected with `40301`/`40303`, never silently defaulted to a scope.
- When a client cannot resolve a tenant projection, it MUST still send the request with its
  credential and let the server resolve scope or reject it. A client-side throw before dispatch is
  a defect: it makes routing, account-group selection, and mock accounts unreachable and surfaces
  as "the request was never sent".

Authority: `../sdkwork-specs/API_SPEC.md` section 10, `../sdkwork-specs/FRONTEND_SPEC.md` section 6.

Verification (from the repository root):

```bash
node ../sdkwork-specs/tools/check-api-operation-patterns.mjs --workspace .
node ../sdkwork-specs/tools/sync-agent-tenant-identity-standard.mjs --root . --check
```

The first fails when a protected contract declares a current-tenant selector; the second fails
when this block is out of date.
<!-- /SDKWORK-TENANT-IDENTITY-STANDARD: v1 -->

<!-- SDKWORK-INT64-WIRE-STANDARD: v1 -->
## Int64/LONG Values Cross the JSON Boundary as Decimal Strings (API_SPEC §13.6)

Every 64-bit integer value — Rust `i64`/`u64`, Java `long`, Go `int64`/`uint64`, C# `long`/`ulong` —
MUST cross the HTTP JSON boundary as a decimal string. Native numeric types stay numeric
inside the server, the database, and domain code; only the wire representation is a string.
The rule is decided by the type's range, never by today's sample values: ids currently below
`Number.MAX_SAFE_INTEGER` (2^53) are still strings, because the next allocated id may pass 2^53
and silently round in every JavaScript client, replaying wrong ids into lookups. No frontend
change can recover digits already lost to JSON number parsing, so the backend owns this rule.

- OpenAPI `int64` properties and parameters MUST be `type: string`, `format: int64`, a decimal
  `pattern`, and `x-sdkwork-int64-string: true`. `type: integer, format: int64` is a contract
  violation: generated TypeScript SDKs then emit `number` and browsers round past 2^53.
- Generated TypeScript SDKs MUST keep `int64` as `string` (request bodies, responses, path and
  query parameters, arrays, maps). Frontend code MUST NOT convert ids, snowflake ids, versions,
  sequence numbers, byte counters, or monetary minor units to `number` for storage, comparison,
  formatting, or submission — round-tripping a string through `Number` is a violation even when
  the current sample survives it.
- Rust response DTOs MUST serialize 64-bit wire fields with
  `#[serde(with = "sdkwork_utils_rust::serde_int64")]` (`i64`) or
  `#[serde(with = "sdkwork_utils_rust::serde_uint64")]` (`u64`), or the `::option` variant; other
  languages' HTTP adapters MUST write the same decimal strings. Request boundaries MUST parse
  inbound int64 strings (accepting the legacy numeric form only where a lenient reader is
  documented) and pass native numerics into domain and database code.
- The only exemption is a document declared `x-sdkwork-int64-openai-compat: true` mirroring a
  third-party wire protocol whose values stay below 2^53 (API_SPEC §13.6); the marker MUST be
  present on the authority and every derived mirror.

Authority: `../sdkwork-specs/API_SPEC.md` section 13.6, `../sdkwork-specs/SDK_SPEC.md` (generated SDK int64 mapping).

Verification (from the repository root):

```bash
node ../sdkwork-specs/tools/check-api-operation-patterns.mjs --workspace .
node ../sdkwork-specs/tools/sync-agent-int64-wire-standard.mjs --root . --check
```

The first fails when a contract declares `type: integer, format: int64` or omits the int64-string
marker; the second fails when this block is out of date.
<!-- /SDKWORK-INT64-WIRE-STANDARD: v1 -->

<!-- SDKWORK-OEM-DEPLOYMENT-STANDARD: v1 -->
## OEM Deployment And Release (Progressive Loading)

An OEM/white-label build selects exactly one binding from `etc/oem/oem.catalog.json` and
`etc/oem/<key>/oem.json`. Load the following authority sections only when the current task
touches OEM binding, domain selection, release/packaging, access-token generation, operator
credentials, or deployment. Do not eagerly load them for unrelated work.

1. `../sdkwork-specs/OEM_DEPLOYMENT_SPEC.md` §2-§9 — catalog/binding, selection, lifecycle origins,
   surface anchors and set validation.
2. `../sdkwork-specs/OEM_SURFACE_CONFIG_SPEC.md` §2-§7 — explicit `--oem-domain`, domain-named
   surface-config sets, build context and artifact readback.
3. `../sdkwork-specs/APP_ACCESS_TOKEN_SPEC.md` §2.1, §8 — OEM token matrix and runtime API refresh.
4. `../sdkwork-specs/IAM_APPLICATION_BOOTSTRAP_SPEC.md` §5.2 — domain-isolated local operator profile.
5. `../sdkwork-specs/PACKAGING_SPEC.md` §4.0, `../sdkwork-specs/RELEASE_SPEC.md` §4, and
   `../sdkwork-specs/GITHUB_WORKFLOW_SPEC.md` §4 — access-token env hook, artifact identity, and
   release preflight.
6. `../sdkwork-specs/SDKWORK_DEPLOY_SPEC.md` §16 — OEM deployment and remote access.
7. `../sdkwork-specs/OEM_BRANDING_SPEC.md` — only when installed/desktop brand identity is touched.

Rules (the linked specs remain authoritative):

- Release, package, and public-token generation MUST pass `--oem-domain <domain>` or
  `SDKWORK_OEM_DOMAIN`; the catalog default is never a release input.
- Before building, packaging, creating an image/installer, or deploying, materialize/verify the
  selected domain's build context:
  `node ../sdkwork-specs/tools/oem-build-context.mjs --root . --oem-domain <domain>`
  (add `--check` in a read-only gate). This writes the canonical carriers and the
  domain-named OEM env set `etc/oem/<key>/config/<domain>/<domain>.<surfaceId>.<profileId>.<env|json>`.
- The OEM env file is the build input. It carries the selected binding's API base URL, application
  entry base URL, and public application token. Build, package, and deploy MUST use the file for
  the same domain; never build from the canonical default-brand env and rewrite its base URL or
  token after compilation. That pairs another brand's token with the customer IAM and fails with
  `40103 invalid or expired IAM access token`.
- Build and package wrappers MUST accept/forward `--oem-domain <domain>` (or export
  `SDKWORK_OEM_DOMAIN` to every child tool), including `sdkwork-app build`, browser/app builds,
  `bin/apps-build.sh`, `bin/apps-package.sh`, `bin/apps-pkg-installer.sh`, and
  `bin/docker-image.sh build`. A missing domain for an OEM-hosting module fails before output and
  names the OEM env path to use.
- The GitHub packaging entrypoint MUST pass the `oem_domain` input to the reusable
  `sdkwork-package.yml` workflow (falling back to the repository variable
  `SDKWORK_OEM_DOMAIN`). A reusable workflow run for a module with `etc/oem/oem.catalog.json`
  and no domain fails at the release-token preflight.
- Public application tokens are generated locally but require the OEM domain. A signed runtime
  token refresh MUST call the selected binding's `environments.<environment>.iamBaseUrl` at
  `appAccessTokens.create`; a missing local operator fails closed.
- Local operator profiles live only at `~/.sdkwork/iam-bootstrap/<domain>/<profile>.json`;
  issued credential bundles live only at
  `~/.sdkwork/oem/<domain>/<application-code>/credentials/<profile-id>.json`. Never read the
  flat/legacy profile or a sibling domain's credential.
- Packaging of every application architecture/OS runs `../sdkwork-specs/tools/release-access-token-hook.mjs`
  (or the reusable workflow's release-token preflight) before build, with anchor enforcement;
  a missing, stale, foreign or placeholder token env file blocks the run.
- Remote deployment for a selected OEM domain uses key-based non-interactive
  `ssh ubuntu@api.<brand.primaryDomain>` (production API role host; tier hosts use
  `api-<tier>.<brand.primaryDomain>`). Never deploy to another OEM's host, prompt for a password,
  or fall back when the key/operator is missing.
- Deployment entrypoints (`bin/apps-deploy.sh`, `bin/docker-deploy.sh`, and the bundle
  `deploy.sh`) MUST require `--oem-domain <domain>` for an OEM-hosting module, verify the built
  artifact/runtime document records that OEM key, binding digest, API origin, and application
  origin (and, for browser artifacts, that the dist embeds the selected OEM env token), and print
  the OEM env configuration paths they verified. A deployment without a domain or with an
  artifact from a sibling/default OEM fails before SSH or mutation.
- The server's default invite-free login (`login_required=false`) never substitutes for the
  domain-local operator credential.

Do not hand-edit this block; edit the owning sync tool or authority spec and rerun:
`node ../sdkwork-specs/tools/sync-agent-oem-standard.mjs --root . --apply`.
<!-- /SDKWORK-OEM-DEPLOYMENT-STANDARD: v1 -->
