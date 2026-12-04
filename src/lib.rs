extern crate self as claviron;

/// The axum this workspace resolves. A consumer that builds routes with
/// `claviron::axum` cannot end up with two of them.
#[cfg(feature = "axum")]
pub use axum;
#[cfg(feature = "application")]
pub use claviron_app as app;
#[cfg(feature = "auth")]
pub use claviron_auth as auth;
#[cfg(feature = "bench")]
pub mod bench;
#[cfg(feature = "server")]
pub mod server;
#[cfg(feature = "cache")]
pub use claviron_cache as cache;
#[cfg(feature = "db")]
pub use claviron_db as db;
#[cfg(feature = "edge")]
pub use claviron_edge as edge;
/// Host and listener configuration types. `edge` owns the runtime;
/// this is the shape its yaml parses into, which a consumer needs to
/// name a listener policy of its own.
#[cfg(feature = "edge")]
pub use claviron_edge::config as edge_config;
#[cfg(feature = "files")]
pub use claviron_files as files;
#[cfg(feature = "geoip")]
pub use claviron_geoip as geoip;
pub use claviron_helpers as helpers;
#[cfg(feature = "hosting")]
pub use claviron_hosting as hosting;
#[cfg(feature = "http")]
pub use claviron_http as http;
#[cfg(feature = "websocket")]
pub use claviron_http::upgrade as websocket;
#[cfg(feature = "logging")]
pub use claviron_logging as logging;
#[cfg(feature = "module")]
pub use claviron_module as module;
#[cfg(any(feature = "orbit", feature = "rate-limit"))]
pub use claviron_orbit as orbit;
/// Compile application and host routing plans.
#[cfg(feature = "pipeline")]
pub use claviron_pipeline as pipeline;
#[cfg(feature = "resolver")]
pub use claviron_resolver as resolver;
#[cfg(feature = "runtime")]
pub use claviron_runtime as runtime;
#[cfg(feature = "metrics")]
pub use claviron_runtime::metrics;
#[cfg(feature = "runtime")]
pub use claviron_runtime::*;
#[cfg(feature = "supervisor")]
pub use claviron_supervisor as supervisor;
#[cfg(feature = "sys")]
pub use claviron_sys as sys;
#[cfg(feature = "tasks")]
pub use claviron_tasks as tasks;
#[cfg(feature = "tls")]
pub use claviron_tls as tls;
/// Named listeners and HTTP connection drivers.
#[cfg(feature = "transport")]
pub use claviron_transport as transport;
pub use claviron_types as types;
#[cfg(feature = "ssl")]
pub use claviron_types::ssl;
#[cfg(feature = "upstream")]
pub use claviron_upstream as upstream;
pub use error::{Error, Result};
pub use orbitive;
#[cfg(feature = "warp")]
pub use warp;
#[cfg(feature = "server")]
mod builder;
#[cfg(feature = "clients")]
pub mod clients;
#[cfg(feature = "server")]
pub use builder::{Claviron, Options, Package, Role};
#[cfg(feature = "runtime")]
pub mod feature;
#[cfg(feature = "runtime")]
pub use feature::{Definition, Feature};
#[cfg(feature = "supervisor")]
pub use server::Workers;
#[cfg(feature = "server")]
pub use server::{Server, ServerOptions, bootstrap};
mod error;
