# PostgreSQL Migrations

Authoritative Compute migrations use sortable `*.up.sql` files with explicit
SDKWork migration metadata. The immutable `0001_compute_baseline.sql` anchors
the original schema. The ordered migration set is the upgrade path for
databases provisioned before that baseline and for later contract versions.
See `20261129_add_compute_resource_quotas.plan.md` for the `0.2.0` migration
scope, compatibility window, and forward-fix policy.
Application rollback is governed by each migration plan. Database migrations
are not automatically reversed.

SQLite migrations are forbidden in this authoritative-server root.
