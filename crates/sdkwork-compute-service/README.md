# SDKWORK Compute Service

This crate owns Compute domain models, the repository port, service use cases,
and the runtime execution provider port consumed by SDKWORK VM. Compute remains
the authority for node, offering, instance, and allocation records. VM owns
provider implementations and runtime execution.

## Runtime Provider Contract

`RuntimeOperationProvider` is the Compute-owned Rust integration contract for
one already-authorized operation. Requests identify the selected provider and
Compute node, carry tenant/subject/project and correlation context, and include
stable task/operation/idempotency identifiers, a fencing generation, and an
absolute deadline. Providers return normalized observations and sanitized
failure classes. An ambiguous outcome must be reconciled by inspecting provider
state before a side-effecting retry.

The adapter must reject capabilities it does not implement. In particular,
provider-specific limitations such as disk management must be reported as
unsupported instead of silently ignored. Provider credentials and untrusted
provider error text must not appear in observations or logs.

## Readiness Boundary

This port does not provide durable lifecycle task storage, atomic idempotency
reservation, worker leases, desired-versus-observed state persistence,
fencing/version compare-and-set, or public HTTP authorization. The current
internal HTTP router uses raw tenant headers and placeholder trace IDs, so it
is scaffolding rather than a production tenant lifecycle API. Production
lifecycle execution requires those Compute controls and framework-resolved
request context before exposing commands to consumers.

Focused verification:

```bash
cargo test -p sdkwork-compute-service --lib --tests
cargo check -p sdkwork-compute-repository-sqlx
```
