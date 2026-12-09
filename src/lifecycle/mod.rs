//! Unix signals and optional Linux service-manager notification.
#[cfg(all(test, unix, feature = "http-metrics"))]
pub(crate) mod http_resilience_tests;
pub mod notify;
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
    options: &crate::status::Options,
) -> Result<(), CliError> {
    use tokio::signal::unix::{SignalKind, signal};
    if options.status_interval.is_zero() || options.stats_interval.is_zero() {
        return Err(
            crate::status::Error::Policy("status and stats intervals must be positive").into(),
        );
    }
    let mut server = crate::status::socket::Server::bind(options).await?;
    #[cfg(feature = "http-metrics")]
    let mut http = match options.metrics_listen {
        Some(address) => Some(crate::status::http::Server::bind(address).await?),
        None => None,
    };
    #[cfg(all(test, feature = "http-metrics"))]
    http_resilience_tests::HTTP.with(|slot| {
        *slot.borrow_mut() = http.as_ref().map(crate::status::http::Server::abort_handle);
    });
    if let Some(history) = crate::status::load(&options.file())? {
        runtime.restore_history(history);
    }
    let mut persistence = tokio::time::interval(options.status_interval);
    persistence.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut summary = tokio::time::interval(options.stats_interval);
    summary.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut previous = None;
    let mut persistence_failures = 0u64;
    let mut hup = signal(SignalKind::hangup()).map_err(|_| CliError::Signals)?;
    let mut usr1 = signal(SignalKind::user_defined1()).map_err(|_| CliError::Signals)?;
    let mut usr2 = signal(SignalKind::user_defined2()).map_err(|_| CliError::Signals)?;
    let mut term = signal(SignalKind::terminate()).map_err(|_| CliError::Signals)?;
    let mut interrupt = signal(SignalKind::interrupt()).map_err(|_| CliError::Signals)?;
    let mut notifier = notify::Notifier::from_env();
    notifier.send("READY=1");
    let mut status = tokio::time::interval(Duration::from_secs(1));
    status.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut watchdog = tokio::time::interval(
        notifier
            .watchdog_interval()
            .unwrap_or(Duration::from_secs(3600)),
    );
    watchdog.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            Some(query) = server.next() => query.answer(runtime.router().status_report()),
            query = async {
                #[cfg(feature = "http-metrics")]
                if let Some(server) = &mut http {
                    return server.next().await;
                }
                std::future::pending::<Option<tokio::sync::oneshot::Sender<crate::status::Report>>>().await
            } => {
                if let Some(query) = query {
                    let _ = query.send(runtime.router().status_report());
                } else {
                    #[cfg(feature = "http-metrics")]
                    if let Some(mut server) = http.take() {
                        server.log_failure().await;
                    }
                }
            }
            _ = persistence.tick() => {
                match crate::status::save(&options.file(), &runtime.router().status_report()) {
                    Err(error) => {
                        if persistence_failures == 0 {
                            tracing::error!(%error, "cannot persist status snapshot; check storage and permissions");
                        }
                        persistence_failures = persistence_failures.saturating_add(1);
                    }
                    Ok(()) if persistence_failures > 0 => {
                        tracing::info!(suppressed = persistence_failures - 1, "status persistence recovered");
                        persistence_failures = 0;
                    }
                    Ok(()) => {}
                }
            }
            _ = summary.tick() => {
                let current = runtime.router().stats().clone();
                if previous.as_ref() != Some(&current) {
                    runtime.router().dump_stats();
                    previous = Some(current);
                }
            }
            result = runtime.run() => result?,
            _ = hup.recv() => { reload(runtime, brokers, rules, allow_loops, timeout).await; }
            _ = usr1.recv() => runtime.router().dump_stats(),
            _ = usr2.recv() => runtime.reset_stats(),
            _ = term.recv() => break,
            _ = interrupt.recv() => break,
            _ = status.tick() => {
                let (n, m) = runtime.broker_status();
                notifier.send(&format!("STATUS={n}/{m} brokers connected"));
            }
            _ = watchdog.tick(), if notifier.watchdog_interval().is_some() => notifier.send("WATCHDOG=1"),
        }
    }
    notifier.send("STOPPING=1");
    runtime.shutdown(timeout).await?;
    runtime.router().dump_stats();
    crate::status::save(&options.file(), &runtime.router().status_report())?;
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
    options: &crate::status::Options,
) -> Result<(), CliError> {
    #[cfg(feature = "http-metrics")]
    if options.metrics_listen.is_some() {
        return Err(crate::status::Error::Policy("HTTP service currently requires Unix").into());
    }
    let _ = options;
    tokio::select! {
        result = runtime.run() => result?,
        result = tokio::signal::ctrl_c() => { result.map_err(|_| CliError::Signals)?; }
    }
    runtime.shutdown(timeout).await?;
    Ok(())
}
