//! kafko — speak Kafka from your terminal.
//!
//! The binary lives in `main.rs`; this library exposes the pieces so they can
//! be reused (and tested) independently: a pure-Rust Kafka client
//! ([`kafka`]), output formatters ([`mod@format`]), TOML profiles ([`config`]),
//! the command tree ([`cli`]) and the interactive UI ([`tui`]).

pub mod cli;
pub mod config;
pub mod format;
pub mod kafka;
pub mod tui;

/// Build metadata embedded by build.rs.
pub mod build_info {
    pub const VERSION: &str = env!("KAFKO_VERSION");
    pub const COMMIT: &str = env!("KAFKO_COMMIT");
    pub const DATE: &str = env!("KAFKO_BUILD_DATE");
    pub const RUSTC: &str = env!("KAFKO_RUSTC");
    pub const TARGET: &str = env!("KAFKO_TARGET");
}
