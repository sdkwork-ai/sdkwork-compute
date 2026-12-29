//! API assembly for sdkwork-compute.
//! Application bootstrap lives in `bootstrap.rs`; route inventory is in `assembly-manifest.json`.
// SDKWORK-ASSEMBLY-LIB-CUSTOM: preserve the shared-pool and route-manifest exports.

mod bootstrap;
mod context;
mod generated;
mod route_manifest;

pub use bootstrap::{
    assemble_api_router, assemble_api_router_with_pool, migrate_database_from_env, route_manifest,
    web_module, ApiAssembly,
};

pub fn assembly_route_count() -> usize {
    generated::ROUTE_CRATE_COUNT
}
