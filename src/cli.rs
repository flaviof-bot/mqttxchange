//! CLI and deterministic configuration discovery for offline checking.
use crate::{
    config::{Snapshot, duration::Window},
    mqtt::transport::{Message, Qos},
    offline::{
        Format, OfflineError, explain,
        simulate::{self, Options},
    },
};
use clap::Parser;
use std::{io::IsTerminal, path::PathBuf, time::Duration};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

/// Validate an MQTT exchange configuration without contacting any broker.
#[derive(Debug, Parser)]
#[command(version, about)]
#[allow(clippy::struct_excessive_bools)] // Independent command-line switches.
pub struct Cli {
    /// Offline dry run; omit for the validation flags below.
    #[command(subcommand)]
    pub command: Option<Command>,
    /// Read-only local status and persistence settings.
    #[command(flatten)]
    pub status: crate::status::Options,
    /// Broker YAML path (overrides `MQTTXCHANGE_BROKERS` and search paths).
    #[arg(long, global = true)]
    pub brokers: Option<PathBuf>,
    /// Rules YAML path (overrides `MQTTXCHANGE_RULES` and search paths).
    #[arg(long, global = true)]
    pub rules: Option<PathBuf>,
    /// Validate both files, print provenance and exit without networking.
    #[arg(long)]
    pub check: bool,
    /// Print resolved sessions and rule bindings without contacting brokers.
    #[arg(long)]
    pub print_plan: bool,
    /// Connect once to every broker, print success / auth-failure / tls-failure /
    /// timeout / unreachable / refused with latency, then exit (1 unless all succeed).
    #[arg(long)]
    pub probe: bool,
    /// Disable loop protection (dangerous, including for retained messages).
    #[arg(long, global = true)]
    pub allow_loops: bool,
    /// Instance component of client ids; overrides `MQTTXCHANGE_INSTANCE` and hostname.
    #[arg(long, global = true)]
    pub client_id_prefix: Option<String>,
    /// Logging threshold; `RUST_LOG` applies when this is omitted.
    #[arg(long, global = true, value_parser = ["error", "warn", "info", "debug", "trace", "off"])]
    pub log_level: Option<String>,
    /// Log MQTT message metadata at debug, with all other diagnostics at info.
    #[arg(long, global = true, conflicts_with = "log_level")]
    pub log_messages: bool,
    /// Maximum payload bytes at trace (escaped; zero hides contents).
    #[arg(long, global = true, default_value_t = 256)]
    pub log_payload_limit: usize,
    /// Maximum paced queue drain before disconnecting (e.g. 5s).
    #[arg(long, default_value = "5s", value_parser = parse_window)]
    pub drain_timeout: Duration,
    /// Byte cap on rewritten topics in runtime and dry runs (default/maximum: 65535).
    #[arg(long, global = true)]
    pub max_topic_bytes: Option<usize>,
}

/// Offline dry runs: no broker is contacted and no credential is printed.
#[derive(Debug, clap::Subcommand)]
pub enum Command {
    /// Inspect live counters without loading configuration or contacting brokers.
    Status(crate::status::Args),
    /// Show what every rule would do with one hypothetical message, and why.
    Explain(ExplainArgs),
    /// Replay a file of messages through the real router on a virtual clock.
    Simulate(SimulateArgs),
}

/// `explain` options.
#[derive(Debug, clap::Args)]
pub struct ExplainArgs {
    /// Concrete topic of the hypothetical message (no wildcards).
    #[arg(long)]
    pub topic: String,
    /// Payload text; empty when omitted.
    #[arg(long, default_value = "")]
    pub payload: String,
    /// Set the retain flag; with an empty payload this is a retained delete.
    #[arg(long)]
    pub retain: bool,
    /// Inbound `QoS`, carried through unchanged.
    #[arg(long, default_value_t = 0, value_parser = clap::value_parser!(u8).range(0..=2))]
    pub qos: u8,
    /// Output format.
    #[arg(long, value_enum, default_value_t = Format::Text)]
    pub format: Format,
}

/// `simulate` options.
#[derive(Debug, clap::Args)]
pub struct SimulateArgs {
    /// Message file; the format is documented in CONFIGURATION.md.
    #[arg(long)]
    pub input: PathBuf,
    /// Stop after this much virtual time (e.g. 10s); default: run until drained.
    #[arg(long = "for", value_parser = parse_window)]
    pub for_: Option<Duration>,
    /// Output format.
    #[arg(long, value_enum, default_value_t = Format::Text)]
    pub format: Format,
}

pub(crate) fn parse_window(text: &str) -> Result<Duration, String> {
    text.parse::<Window>()
        .map(|window| window.0)
        .map_err(|error| error.to_string())
}

/// Startup errors, without untrusted configuration values.
#[derive(Debug, thiserror::Error)]
pub enum CliError {
    /// Local read-only status or snapshot failure.
    #[error(transparent)]
    Status(#[from] crate::status::Error),
    /// No configuration was found in the documented search paths.
    #[error("{0}:1:1: configuration not found; set an explicit path or MQTTXCHANGE variable")]
    NotFound(String),
    /// A located configuration did not validate.
    #[error(transparent)]
    Config(#[from] crate::config::ConfigError),
    /// Local session setup failure (not broker availability).
    #[error(transparent)]
    Runtime(#[from] crate::mqtt::runtime::RuntimeError),
    /// Internal router contract failure.
    #[error(transparent)]
    Router(#[from] crate::route::router::RouterError),
    /// Local Tokio runtime setup failure.
    #[error("cannot initialize network runtime")]
    Executor,
    /// Invalid filter or already initialized logging.
    #[error("cannot initialize logging; expected a valid RUST_LOG filter")]
    Logging,
    /// Signal registration failed.
    #[error("cannot register process signal handlers")]
    Signals,
    /// A session plan could not be constructed.
    #[error(transparent)]
    Plan(#[from] crate::config::plan::PlanError),
    /// `--probe` found at least one broker that did not accept a connection.
    #[error("probe: {failed} of {total} brokers did not accept a connection; see the lines above")]
    Probe {
        /// Brokers that failed.
        failed: usize,
        /// Brokers probed.
        total: usize,
    },
    /// `--probe` could not start.
    #[error(transparent)]
    ProbeSetup(#[from] crate::mqtt::probe::ProbeError),
    /// Non-Unix callers must supply an explicit instance if the OS name is unavailable.
    #[error("cannot determine hostname; set --client-id-prefix or MQTTXCHANGE_INSTANCE")]
    Hostname,
    /// An `explain` or `simulate` dry run failed.
    #[error(transparent)]
    Offline(#[from] OfflineError),
    /// The `simulate --input` file could not be read.
    #[error("{0}:1:1: cannot read simulate input; expected a readable UTF-8 file")]
    Input(String),
}

/// Discover a file with injectable environment and filesystem predicates.
///
/// # Errors
/// Returns `NotFound` if no default exists. Explicit and environment paths never fall back.
pub fn discover(
    explicit: Option<PathBuf>,
    kind: &str,
    env: &impl Fn(&str) -> Option<String>,
    exists: &impl Fn(&std::path::Path) -> bool,
) -> Result<PathBuf, CliError> {
    if let Some(path) = explicit {
        return Ok(path);
    }
    if let Some(path) = env(&format!("MQTTXCHANGE_{}", kind.to_ascii_uppercase())) {
        return Ok(PathBuf::from(path));
    }
    let filename = format!("{kind}.yaml");
    let mut candidates = vec![PathBuf::from(&filename)];
    if let Some(xdg) = env("XDG_CONFIG_HOME") {
        candidates.push(PathBuf::from(xdg).join("mqttxchange").join(&filename));
    }
    candidates.push(PathBuf::from("/etc/mqttxchange").join(&filename));
    candidates
        .into_iter()
        .find(|path| exists(path))
        .ok_or(CliError::NotFound(filename))
}

/// Run the currently supported offline command, emitting one-shot lifecycle diagnostics.
///
/// # Errors
/// Returns configuration, discovery or startup errors for the main shim to map to exit 1.
pub fn run(cli: Cli) -> Result<(), CliError> {
    // A dry run's report is its output; routine lifecycle lines would only be noise.
    let default_level = if cli.command.is_some() {
        "warn"
    } else {
        "info"
    };
    let level = cli
        .log_level
        .unwrap_or_else(|| std::env::var("RUST_LOG").unwrap_or_else(|_| default_level.to_owned()));
    let filter = crate::logging::filter(&level, cli.log_messages)?;
    crate::logging::set_payload_limit(cli.log_payload_limit);
    tracing_subscriber::registry()
        .with(filter)
        // Raw dependency events can contain credentials or whole packets.
        .with(tracing_subscriber::filter::filter_fn(
            crate::logging::application_target,
        ))
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(std::io::stderr)
                .with_ansi(std::io::stderr().is_terminal())
                .without_time(),
        )
        .try_init()
        .map_err(|_| CliError::Logging)?;
    if let Some(Command::Status(args)) = &cli.command {
        #[cfg(unix)]
        return executor()?
            .block_on(crate::status::client(&cli.status, args))
            .map_err(CliError::from);
        #[cfg(not(unix))]
        return Err(crate::status::Error::Policy("status requires Unix").into());
    }
    let env = |name: &str| std::env::var(name).ok();
    let brokers = discover(cli.brokers, "brokers", &env, &|p| p.is_file())?;
    let rules = discover(cli.rules, "rules", &env, &|p| p.is_file())?;
    let snapshot = Snapshot::load_with_options(
        &brokers,
        &rules,
        &env,
        cli.allow_loops,
        crate::config::loopcheck::Limits::default(),
    )?;
    if let Some(command) = cli.command {
        print!("{}", dry_run(&snapshot, command, cli.max_topic_bytes)?);
        return Ok(());
    }
    let instance = cli
        .client_id_prefix
        .or_else(|| env("MQTTXCHANGE_INSTANCE"))
        .map_or_else(hostname, Ok)?;
    let plan = crate::config::plan::Plan::build(&snapshot, &instance)?;
    tracing::info!(
        brokers = snapshot.brokers.len(),
        rules = snapshot.rules.len(),
        sessions = plan.sessions.len(),
        version = env!("CARGO_PKG_VERSION"),
        "configuration validated"
    );
    for warning in &snapshot.warnings {
        tracing::warn!(diagnostic = %warning, "configuration warning; startup permitted");
    }
    for session in &plan.sessions {
        tracing::info!(broker = %session.broker, session = %session.client_id, host = %session.endpoint.0, port = session.endpoint.1, "session planned; client id must be unique across instances");
    }
    if cli.check {
        print!("{}", snapshot.check_report());
        println!("sessions: {}", plan.sessions.len());
    }
    if cli.print_plan {
        print!("{}", plan.render());
    }
    if cli.probe {
        return probe(&snapshot);
    }
    if !cli.check && !cli.print_plan {
        executor()?.block_on(async {
            let mut runtime = crate::mqtt::runtime::Runtime::with_topic_limit(
                std::sync::Arc::new(snapshot),
                &instance,
                cli.max_topic_bytes,
            )?;
            crate::lifecycle::serve(
                &mut runtime,
                &brokers,
                &rules,
                cli.allow_loops,
                cli.drain_timeout,
                &cli.status,
            )
            .await?;
            Ok::<(), CliError>(())
        })?;
    }
    Ok(())
}

fn executor() -> Result<tokio::runtime::Runtime, CliError> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| CliError::Executor)
}

/// Connect to every broker once and print one classified line per broker.
fn probe(snapshot: &Snapshot) -> Result<(), CliError> {
    let reports = executor()?.block_on(crate::mqtt::probe::probe(
        snapshot,
        crate::mqtt::probe::PROBE_TIMEOUT,
    ))?;
    print!("{}", crate::mqtt::probe::render(&reports));
    let failed = reports.iter().filter(|r| r.outcome.is_err()).count();
    if failed > 0 {
        return Err(CliError::Probe {
            failed,
            total: reports.len(),
        });
    }
    Ok(())
}

/// Render an `explain` or `simulate` report for a validated snapshot.
fn dry_run(
    snapshot: &Snapshot,
    command: Command,
    topic_limit: Option<usize>,
) -> Result<String, CliError> {
    match command {
        Command::Status(_) => {
            Err(crate::status::Error::Policy("status does not use configuration").into())
        }
        Command::Explain(args) => {
            let qos = match args.qos {
                0 => Qos::AtMostOnce,
                1 => Qos::AtLeastOnce,
                _ => Qos::ExactlyOnce,
            };
            let message = Message {
                topic: args.topic,
                payload: args.payload.into_bytes(),
                qos,
                retain: args.retain,
            };
            Ok(explain::explain(
                snapshot,
                &message,
                topic_limit,
                args.format,
            )?)
        }
        Command::Simulate(args) => {
            let file = args.input.display().to_string();
            let text =
                std::fs::read_to_string(&args.input).map_err(|_| CliError::Input(file.clone()))?;
            let inputs = crate::offline::input::parse(&text, &file).map_err(OfflineError::from)?;
            let options = Options {
                until: args.for_,
                topic_limit,
            };
            Ok(simulate::simulate(
                snapshot,
                &inputs,
                options,
                &file,
                args.format,
            )?)
        }
    }
}

#[allow(clippy::unnecessary_wraps)] // The non-Unix branch can fail.
fn hostname() -> Result<String, CliError> {
    #[cfg(unix)]
    {
        Ok(rustix::system::uname()
            .nodename()
            .to_string_lossy()
            .into_owned())
    }
    #[cfg(not(unix))]
    {
        std::env::var("COMPUTERNAME").map_err(|_| CliError::Hostname)
    }
}
