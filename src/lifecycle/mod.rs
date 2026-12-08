//! Unix signals and optional Linux service-manager notification.
pub mod notify;
#[cfg(unix)]
use crate::status::server::{SNAPSHOT_INTERVAL, StatusService};
use crate::{
    cli::CliError,
    config::{Snapshot, loopcheck::Limits},
    mqtt::runtime::Runtime,
};
use std::{path::Path, sync::Arc, time::Duration};

/// Load both files and all local connection material before touching live state.
/// Errors are logged and deliberately do not escape to the process boundary.
pub async fn reload(
    runtime: &mut Runtime,
    brokers: &Path,
    rules: &Path,
    allow_loops: bool,
    timeout: Duration,
) -> bool {
    let result = match Snapshot::load_with_options(
        brokers,
        rules,
        &|key| std::env::var(key).ok(),
        allow_loops,
        Limits::default(),
    ) {
        Ok(snapshot) => runtime
            .reload(Arc::new(snapshot), timeout)
            .await
            .map_err(|e| e.to_string()),
        Err(error) => Err(error.to_string()),
    };
    match result {
        Ok(()) => {
            for diagnostic in &runtime.snapshot().warnings {
                tracing::warn!(%diagnostic, "reloaded configuration warning");
            }
            true
        }
        Err(error) => {
            tracing::error!(%error, "reload rejected; running snapshot, sessions and queues unchanged");
            false
        }
    }
}

/// Own signal registration, notifications, runtime driving and graceful exit.
/// # Errors
/// Signal setup or internal routing contract failure, never broker unavailability.
#[cfg(unix)]
pub async fn serve(
    runtime: &mut Runtime,
    brokers: &Path,
    rules: &Path,
    allow_loops: bool,
    timeout: Duration,
) -> Result<(), CliError> {
    serve_with_status(runtime, brokers, rules, allow_loops, timeout, None).await
}

/// [`serve`] plus the status surface: the socket answers from a copy refreshed
/// every second, the snapshot is rewritten every 60 s and at shutdown, and
/// `SIGUSR1`, `SIGUSR2` and the periodic summary all use the same report.
/// # Errors
/// Signal setup or internal routing contract failure, never broker unavailability.
#[cfg(unix)]
pub async fn serve_with_status(
    runtime: &mut Runtime,
    brokers: &Path,
    rules: &Path,
    allow_loops: bool,
    timeout: Duration,
    mut status: Option<StatusService>,
) -> Result<(), CliError> {
    use tokio::{
        signal::unix::{SignalKind, signal},
        time::{Instant, interval_at},
    };
    let mut hup = signal(SignalKind::hangup()).map_err(|_| CliError::Signals)?;
    let mut usr1 = signal(SignalKind::user_defined1()).map_err(|_| CliError::Signals)?;
    let mut usr2 = signal(SignalKind::user_defined2()).map_err(|_| CliError::Signals)?;
    let mut term = signal(SignalKind::terminate()).map_err(|_| CliError::Signals)?;
    let mut interrupt = signal(SignalKind::interrupt()).map_err(|_| CliError::Signals)?;
    let mut notifier = notify::Notifier::from_env();
    notifier.send("READY=1");
    let mut status_tick = tokio::time::interval(Duration::from_secs(1));
    status_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut watchdog = tokio::time::interval(
        notifier
            .watchdog_interval()
            .unwrap_or(Duration::from_secs(3600)),
    );
    watchdog.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let every = status
        .as_ref()
        .map_or(Duration::from_secs(3600), |s| s.options().stats_interval)
        .max(Duration::from_secs(1));
    let mut summary = interval_at(Instant::now() + every, every);
    let mut snapshot = interval_at(Instant::now() + SNAPSHOT_INTERVAL, SNAPSHOT_INTERVAL);
    if let Some(service) = &status {
        service.publish(runtime.router());
    }
    loop {
        tokio::select! {
            result = runtime.run() => result?,
            _ = hup.recv() => {
                if reload(runtime, brokers, rules, allow_loops, timeout).await {
                    if let Some(service) = status.as_mut() {
                        service.reloaded(runtime.router());
                    }
                }
            }
            _ = usr1.recv() => match &status {
                Some(service) => service.dump(runtime.router()),
                None => runtime.router().dump_stats(),
            },
            _ = usr2.recv() => {
                if let Some(service) = status.as_mut() {
                    service.reset(runtime.router());
                }
                runtime.reset_stats();
            }
            _ = term.recv() => break,
            _ = interrupt.recv() => break,
            _ = status_tick.tick() => {
                let (n, m) = runtime.broker_status();
                notifier.send(&format!("STATUS={n}/{m} brokers connected"));
                if let Some(service) = &status {
                    service.publish(runtime.router());
                }
            }
            _ = summary.tick(), if status.is_some() => {
                if let Some(service) = status.as_mut() {
                    service.summary(runtime.router());
                }
            }
            _ = snapshot.tick(), if status.is_some() => {
                if let Some(service) = status.as_mut() {
                    service.snapshot(runtime.router());
                }
            }
            _ = watchdog.tick(), if notifier.watchdog_interval().is_some() => notifier.send("WATCHDOG=1"),
        }
    }
    notifier.send("STOPPING=1");
    let result = runtime.shutdown(timeout).await;
    runtime.router().dump_stats();
    if let Some(service) = status {
        service.stop(runtime.router());
    }
    result?;
    Ok(())
}

/// Non-Unix build fallback; Unix signals are unavailable.
/// # Errors
/// Internal routing contract failure.
#[cfg(not(unix))]
pub async fn serve(
    runtime: &mut Runtime,
    _: &Path,
    _: &Path,
    _: bool,
    timeout: Duration,
) -> Result<(), CliError> {
    tokio::select! {
        result = runtime.run() => result?,
        result = tokio::signal::ctrl_c() => { result.map_err(|_| CliError::Signals)?; }
    }
    runtime.shutdown(timeout).await?;
    Ok(())
}
