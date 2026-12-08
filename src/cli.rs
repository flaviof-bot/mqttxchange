//! CLI and deterministic configuration discovery for offline checking.
use crate::status::{client::Request, default_file, default_socket, report::By};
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

/// Validate an MQTT exchange configuration without contacting any broker.
#[derive(Debug, Parser)]
#[command(version, about)]
#[allow(clippy::struct_excessive_bools)] // Independent command-line switches.
pub struct Cli {
    /// Offline dry run; omit for the validation flags below.
    #[command(subcommand)]
    pub command: Option<Command>,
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
    /// Maximum paced queue drain before disconnecting (e.g. 5s).
    #[arg(long, default_value = "5s", value_parser = parse_window)]
    pub drain_timeout: Duration,
    /// Read-only status socket [default: `$XDG_RUNTIME_DIR/mqttxchange/status.sock`,
    /// else `/run/mqttxchange/status.sock`]. Mode 0660; no TCP listener exists.
    #[arg(long)]
    pub status_socket: Option<PathBuf>,
    /// All-time counter snapshot, rewritten atomically every 60 s and at shutdown
    /// [default: `$XDG_STATE_HOME/mqttxchange/status.json`, else `/var/lib/mqttxchange/status.json`].
    #[arg(long)]
    pub status_file: Option<PathBuf>,
    /// Answer status requests only from this uid (and the service's own uid).
    #[arg(long)]
    pub status_peer_uid: Option<u32>,
    /// Interval of the `info` stats summary, logged only when the totals changed.
    #[arg(long, default_value = "300s", value_parser = parse_window)]
    pub stats_interval: Duration,
}

/// Subcommands: offline dry runs, and the read-only `status` query. None of them
/// prints a credential.
#[derive(Debug, clap::Subcommand)]
pub enum Command {
    /// Show what the running service has done: per-rule counters with a TOTAL that
    /// adds up, since boot and all time. Falls back to the snapshot file, saying so.
    Status(StatusArgs),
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
    /// Byte cap on rewritten topics (default and maximum: 65535).
    #[arg(long)]
    pub max_topic_bytes: Option<usize>,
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
    /// Byte cap on rewritten topics (default and maximum: 65535).
    #[arg(long)]
    pub max_topic_bytes: Option<usize>,
}

/// `status` options.
#[derive(Debug, clap::Args)]
pub struct StatusArgs {
    /// Group rows by rule, broker or session; TOTAL is always the sum of the rows.
    #[arg(long, value_enum, default_value_t = By::Rule)]
    pub by: By,
    /// Print only the TOTAL (since boot) and ALL TIME rows.
    #[arg(long)]
    pub totals_only: bool,
    /// Machine-readable output: the full report plus the grouped table.
    #[arg(long)]
    pub json: bool,
    /// Redraw every DUR (e.g. 2s) until interrupted.
    #[arg(long, value_parser = parse_window)]
    pub watch: Option<Duration>,
    /// Service socket [default: as the service's `--status-socket`].
    #[arg(long)]
    pub socket: Option<PathBuf>,
    /// Snapshot read when the socket is unreachable [default: as `--status-file`].
    #[arg(long)]
    pub file: Option<PathBuf>,
}

fn parse_window(text: &str) -> Result<Duration, String> {
    text.parse::<Window>()
        .map(|window| window.0)
        .map_err(|error| error.to_string())
}

/// Startup errors, without untrusted configuration values.
#[derive(Debug, thiserror::Error)]
pub enum CliError {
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
    /// The status socket, snapshot or query failed.
    #[error(transparent)]
    Status(#[from] crate::status::StatusError),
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
#[allow(clippy::too_many_lines)] // One linear startup sequence; each step is a call.
pub fn run(cli: Cli) -> Result<(), CliError> {
    // A dry run's report is its output; routine lifecycle lines would only be noise.
    let default_level = if cli.command.is_some() {
        "warn"
    } else {
        "info"
    };
    let filter = match cli.log_level {
        Some(level) => tracing_subscriber::EnvFilter::try_new(level),
        None => tracing_subscriber::EnvFilter::try_new(
            std::env::var("RUST_LOG").unwrap_or_else(|_| default_level.to_owned()),
        ),
    }
    .map_err(|_| CliError::Logging)?;
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .without_time()
        .try_init()
        .map_err(|_| CliError::Logging)?;
    let env = |name: &str| std::env::var(name).ok();
    if let Some(Command::Status(args)) = &cli.command {
        // Reads the service's socket or snapshot only; no configuration is needed.
        return Ok(crate::status::client::run(&status_request(args, &env))?);
    }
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
        print!("{}", dry_run(&snapshot, command)?);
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
        "configuration validated; offline check complete"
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
        #[cfg(unix)]
        let status = crate::status::server::Options {
            socket: cli.status_socket.unwrap_or_else(|| default_socket(&env)),
            file: cli.status_file.unwrap_or_else(|| default_file(&env)),
            peer_uid: cli.status_peer_uid,
            stats_interval: cli.stats_interval,
        };
        executor()?.block_on(async {
            let mut runtime = crate::mqtt::runtime::Runtime::from_snapshot(
                std::sync::Arc::new(snapshot),
                &instance,
            )?;
            #[cfg(unix)]
            crate::lifecycle::serve_with_status(
                &mut runtime,
                &brokers,
                &rules,
                cli.allow_loops,
                cli.drain_timeout,
                Some(crate::status::server::StatusService::start(status)?),
            )
            .await?;
            #[cfg(not(unix))]
            crate::lifecycle::serve(
                &mut runtime,
                &brokers,
                &rules,
                cli.allow_loops,
                cli.drain_timeout,
            )
            .await?;
            Ok::<(), CliError>(())
        })?;
    }
    Ok(())
}

/// Resolve `status` flags against the documented defaults.
fn status_request(args: &StatusArgs, env: &impl Fn(&str) -> Option<String>) -> Request {
    Request {
        socket: args.socket.clone().unwrap_or_else(|| default_socket(env)),
        file: args.file.clone().unwrap_or_else(|| default_file(env)),
        by: args.by,
        totals_only: args.totals_only,
        json: args.json,
        watch: args.watch,
    }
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
fn dry_run(snapshot: &Snapshot, command: Command) -> Result<String, CliError> {
    match command {
        // Answered in `run` before any configuration is read.
        Command::Status(_) => Ok(String::new()),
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
                args.max_topic_bytes,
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
                topic_limit: args.max_topic_bytes,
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
