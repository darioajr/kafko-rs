//! kafko's command tree (clap).

mod consume;
mod groups;
mod metadata;
mod produce;
mod topics;

use std::future::Future;
use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Result, anyhow};
use clap::{Args, Parser, Subcommand};

use crate::build_info;
use crate::config;
use crate::kafka::{AuthOptions, ClientOptions};

const LONG_ABOUT: &str = "kafko-rs is a modern, container-friendly Kafka CLI.

Produce, consume, and inspect Kafka topics with a Unix pipe philosophy.
No JVM or librdkafka. The default build supports static linking.";

const VERSION: &str = concat!(
    env!("KAFKO_VERSION"),
    " (commit ",
    env!("KAFKO_COMMIT"),
    ", built ",
    env!("KAFKO_BUILD_DATE"),
    ")"
);

#[derive(Debug, Parser)]
#[command(
    name = "kafko-rs",
    about = "kafko-rs — speak Kafka from your terminal",
    long_about = LONG_ABOUT,
    version = VERSION,
    disable_version_flag = false,
    propagate_version = true
)]
pub struct Cli {
    #[command(flatten)]
    pub global: GlobalArgs,

    #[command(subcommand)]
    pub command: Command,
}

/// Flags accepted by every command. They always win over profile values.
#[derive(Debug, Clone, Default, Args)]
pub struct GlobalArgs {
    /// Kafka bootstrap brokers (comma-separated, repeatable)
    #[arg(
        short = 'b',
        long,
        global = true,
        value_delimiter = ',',
        value_name = "HOST:PORT"
    )]
    pub brokers: Vec<String>,

    /// Config profile name
    #[arg(
        short = 'c',
        long,
        global = true,
        default_value = "",
        hide_default_value = true
    )]
    pub profile: String,

    /// Override config directory (default: $XDG_CONFIG_HOME/kafko)
    #[arg(long, global = true, value_name = "DIR")]
    pub config_dir: Option<PathBuf>,

    /// Enable TLS
    #[arg(long, global = true)]
    pub tls: bool,

    /// CA certificate file
    #[arg(
        long,
        global = true,
        default_value = "",
        hide_default_value = true,
        value_name = "FILE"
    )]
    pub tls_ca: String,

    /// Client certificate file (mTLS)
    #[arg(
        long,
        global = true,
        default_value = "",
        hide_default_value = true,
        value_name = "FILE"
    )]
    pub tls_cert: String,

    /// Client key file (mTLS)
    #[arg(
        long,
        global = true,
        default_value = "",
        hide_default_value = true,
        value_name = "FILE"
    )]
    pub tls_key: String,

    /// Skip TLS verification (DANGEROUS)
    #[arg(long, global = true)]
    pub tls_insecure: bool,

    /// Use system OpenSSL for TLS (openssl-tls feature)
    #[arg(long, global = true)]
    pub tls_openssl: bool,

    /// Require verified TLS via OpenSSL 3 with FIPS defaults enabled
    #[arg(long, global = true)]
    pub tls_fips: bool,

    /// Read a bearer token from FILE on each connection (or KAFKO_OAUTH_TOKEN)
    #[arg(long, global = true, default_value = "", hide_default_value = true)]
    pub oauth_token_file: String,

    /// HTTPS OIDC token endpoint for client credentials (oidc feature)
    #[arg(long, global = true, default_value = "", hide_default_value = true)]
    pub oauth_token_url: String,

    /// Space-separated OAuth scopes
    #[arg(long, global = true, default_value = "", hide_default_value = true)]
    pub oauth_scope: String,

    /// PEM CA bundle for the OIDC endpoint
    #[arg(long, global = true, default_value = "", hide_default_value = true)]
    pub oauth_ca_file: String,

    /// Kerberos service name (default kafka, kerberos feature)
    #[arg(long, global = true, default_value = "", hide_default_value = true)]
    pub kerberos_service: String,

    /// SASL mechanism: PLAIN|SCRAM-SHA-256|SCRAM-SHA-512|OAUTHBEARER|GSSAPI
    #[arg(
        long,
        global = true,
        default_value = "",
        hide_default_value = true,
        value_name = "MECH"
    )]
    pub sasl_mechanism: String,

    /// SASL username or OIDC client ID
    #[arg(
        long,
        global = true,
        default_value = "",
        hide_default_value = true,
        value_name = "USER"
    )]
    pub sasl_username: String,

    /// SASL password (or KAFKO_SASL_PASSWORD env)
    #[arg(
        long,
        global = true,
        default_value = "",
        hide_default_value = true,
        value_name = "PASS"
    )]
    pub sasl_password: String,

    /// Command timeout in seconds (admin ops)
    #[arg(long, global = true, default_value_t = 30, value_name = "SECS")]
    pub timeout: u64,

    /// Verbose output
    #[arg(short = 'v', long, global = true)]
    pub verbose: bool,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Consume messages from one or more topics
    #[command(visible_alias = "c", after_help = consume::EXAMPLES)]
    Consume(consume::ConsumeArgs),

    /// Produce messages to a topic from stdin (one record per line)
    #[command(visible_alias = "p", after_help = produce::EXAMPLES)]
    Produce(produce::ProduceArgs),

    /// List, describe, create, and delete topics
    #[command(visible_alias = "topic", subcommand)]
    Topics(topics::TopicsCommand),

    /// List and describe consumer groups
    #[command(visible_alias = "group", subcommand)]
    Groups(groups::GroupsCommand),

    /// Show cluster metadata (brokers, controller)
    #[command(visible_alias = "meta")]
    Metadata,

    /// Launch the interactive Kafka TUI
    #[command(long_about = "Browse topics and tail messages interactively.

Keys (topic list): enter to tail, / to filter, q to quit
Keys (tail view):  esc to go back, / to filter, c to clear, q to quit")]
    Tui,

    /// Print version information
    Version,
}

/// Parses `std::env::args` and runs the selected command.
pub fn run() -> Result<()> {
    let cli = Cli::parse();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    rt.block_on(execute(cli))
}

/// Runs a parsed command line.
pub async fn execute(cli: Cli) -> Result<()> {
    let g = &cli.global;
    match cli.command {
        Command::Consume(a) => consume::run(g, a).await,
        Command::Produce(a) => produce::run(g, a).await,
        Command::Topics(c) => topics::run(g, c).await,
        Command::Groups(c) => groups::run(g, c).await,
        Command::Metadata => metadata::run(g).await,
        Command::Tui => crate::tui::run(resolve_client_options(g)?).await,
        Command::Version => {
            let mut out = std::io::stdout().lock();
            write_version(&mut out)?;
            Ok(())
        }
    }
}

fn write_version(w: &mut dyn Write) -> std::io::Result<()> {
    write!(
        w,
        "kafko-rs {}\ncommit:  {}\nbuilt:   {}\nrustc:   {}\nos/arch: {}/{}\n",
        build_info::VERSION,
        build_info::COMMIT,
        build_info::DATE,
        build_info::RUSTC,
        std::env::consts::OS,
        std::env::consts::ARCH,
    )
}

/// Merges global flags on top of the active profile. Flags take precedence;
/// profile values are the fallback.
pub fn resolve_client_options(g: &GlobalArgs) -> Result<ClientOptions> {
    let cfg = config::load(g.config_dir.as_deref())?;
    let prof = cfg.resolve(&g.profile)?;
    Ok(ClientOptions {
        brokers: if g.brokers.is_empty() {
            prof.brokers
        } else {
            g.brokers.clone()
        },
        client_id: prof.client_id,
        auth: AuthOptions {
            tls_openssl: g.tls_openssl || prof.tls_openssl,
            tls_fips: g.tls_fips || prof.tls_fips,
            oauth_token_file: pick(&g.oauth_token_file, prof.oauth_token_file),
            oauth_token_url: pick(&g.oauth_token_url, prof.oauth_token_url),
            oauth_scope: pick(&g.oauth_scope, prof.oauth_scope),
            oauth_ca_file: pick(&g.oauth_ca_file, prof.oauth_ca_file),
            kerberos_service: pick(&g.kerberos_service, prof.kerberos_service),
            tls: g.tls || prof.tls,
            tls_ca_file: pick(&g.tls_ca, prof.tls_ca_file),
            tls_cert_file: pick(&g.tls_cert, prof.tls_cert_file),
            tls_key_file: pick(&g.tls_key, prof.tls_key_file),
            tls_insecure: g.tls_insecure || prof.tls_insecure,
            sasl_mechanism: pick(&g.sasl_mechanism, prof.sasl_mechanism),
            sasl_username: pick(&g.sasl_username, prof.sasl_username),
            sasl_password: pick(&g.sasl_password, prof.sasl_password),
        },
    })
}

fn pick(flag: &str, profile: String) -> String {
    if flag.is_empty() {
        profile
    } else {
        flag.to_string()
    }
}

/// Bounds an admin operation by `--timeout`.
pub(crate) async fn with_timeout<T>(
    g: &GlobalArgs,
    fut: impl Future<Output = Result<T>>,
) -> Result<T> {
    let secs = g.timeout.max(1);
    tokio::time::timeout(Duration::from_secs(secs), fut)
        .await
        .map_err(|_| anyhow!("timed out after {secs}s"))?
}

/// Resolves on Ctrl-C or SIGTERM.
pub(crate) async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// True when the error chain contains a broken pipe (e.g. `| head`).
pub(crate) fn is_broken_pipe(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        c.downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::BrokenPipe)
    })
}

/// Formats `[1 2 3]` like Go's `%v` for slices.
pub(crate) fn go_slice(v: &[i32]) -> String {
    let parts: Vec<String> = v.iter().map(i32::to_string).collect();
    format!("[{}]", parts.join(" "))
}

/// A tab-aligned table writer (Go's tabwriter with padding 2).
pub(crate) fn table<W: Write>(w: W) -> tabwriter::TabWriter<W> {
    tabwriter::TabWriter::new(w).padding(2).minwidth(0)
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    #[test]
    fn cli_is_well_formed() {
        Cli::command().debug_assert();
    }

    #[test]
    fn flags_win_over_profile() {
        let dir = std::env::temp_dir().join(format!("kafko-cli-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("config.toml"),
            "default_profile = \"p\"\n[profiles.p]\nbrokers = [\"prof:9092\"]\ntls = true\nsasl_mechanism = \"PLAIN\"\nsasl_username = \"prof-user\"\n",
        )
        .unwrap();

        let cli = Cli::parse_from([
            "kafko-rs",
            "--config-dir",
            dir.to_str().unwrap(),
            "metadata",
        ]);
        let o = resolve_client_options(&cli.global).unwrap();
        assert_eq!(o.brokers, vec!["prof:9092"]);
        assert!(o.auth.tls);
        assert_eq!(o.auth.sasl_username, "prof-user");

        let cli = Cli::parse_from([
            "kafko-rs",
            "--config-dir",
            dir.to_str().unwrap(),
            "metadata",
            "-b",
            "a:1,b:2",
            "--sasl-username",
            "flag-user",
        ]);
        let o = resolve_client_options(&cli.global).unwrap();
        assert_eq!(o.brokers, vec!["a:1", "b:2"]);
        assert_eq!(o.auth.sasl_username, "flag-user");
        assert_eq!(o.auth.sasl_mechanism, "PLAIN");
    }

    #[test]
    fn version_output() {
        let mut out = Vec::new();
        write_version(&mut out).unwrap();
        let s = String::from_utf8(out).unwrap();
        assert!(s.starts_with(&format!("kafko-rs {}\ncommit:  ", build_info::VERSION)));
        assert!(s.contains("os/arch: "));
    }

    #[test]
    fn go_slice_format() {
        assert_eq!(go_slice(&[1, 2, 3]), "[1 2 3]");
        assert_eq!(go_slice(&[]), "[]");
    }
}
