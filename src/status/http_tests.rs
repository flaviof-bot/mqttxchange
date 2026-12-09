#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::*;
#[cfg(unix)]
use crate::lifecycle::http_resilience_tests::log_capture;

#[test]
fn accept_classifier_keeps_transient_errors_alive() {
    for kind in [
        io::ErrorKind::ConnectionAborted,
        io::ErrorKind::ConnectionReset,
        io::ErrorKind::Interrupted,
        io::ErrorKind::WouldBlock,
    ] {
        assert_eq!(classify_accept(&io::Error::from(kind)), AcceptAction::Retry);
    }
    #[cfg(unix)]
    for errno in [rustix::io::Errno::MFILE, rustix::io::Errno::NFILE] {
        assert_eq!(
            classify_accept(&io::Error::from_raw_os_error(errno.raw_os_error())),
            AcceptAction::Backoff
        );
    }
    #[cfg(windows)]
    assert_eq!(
        classify_accept(&io::Error::from_raw_os_error(10024)),
        AcceptAction::Backoff
    );
    for kind in [io::ErrorKind::InvalidInput, io::ErrorKind::PermissionDenied] {
        assert_eq!(classify_accept(&io::Error::from(kind)), AcceptAction::Stop);
    }
    #[cfg(unix)]
    assert_eq!(
        classify_accept(&io::Error::from_raw_os_error(
            rustix::io::Errno::BADF.raw_os_error()
        )),
        AcceptAction::Stop
    );
}

#[cfg(unix)]
#[test]
fn accept_logs_only_changes_and_recovery_with_suppressed_counts() {
    let (capture, _guard) = log_capture::Capture::install();
    let mut failures = AcceptFailures::default();
    let aborted = io::Error::from(io::ErrorKind::ConnectionAborted);
    let reset = io::Error::from(io::ErrorKind::ConnectionReset);
    failures.failed(&aborted);
    for _ in 0..7 {
        failures.failed(&aborted);
    }
    failures.failed(&reset);
    for _ in 0..3 {
        failures.failed(&reset);
    }
    failures.recovered();
    failures.recovered();
    failures.failed(&reset);
    let warnings = capture.lines("HTTP accept failed");
    assert_eq!(warnings.len(), 3, "{warnings:?}");
    assert!(warnings[0].contains("WARN") && warnings[0].contains("suppressed=0"));
    assert!(warnings[1].contains("suppressed=7"));
    assert!(warnings[2].contains("suppressed=0"));
    let recovery = capture.lines("HTTP accept recovered");
    assert_eq!(recovery.len(), 1, "{recovery:?}");
    assert!(recovery[0].contains("INFO") && recovery[0].contains("suppressed=3"));
    failures.suppressed = u64::MAX;
    failures.failed(&reset);
    assert_eq!(failures.suppressed, u64::MAX);
}

#[cfg(unix)]
#[tokio::test]
async fn terminal_accept_error_reports_cause_and_suppressed_count() {
    let (capture, _guard) = log_capture::Capture::install();
    let (sender, requests) = mpsc::channel(1);
    let task = tokio::spawn(async move {
        drop(sender);
        ListenerFailure {
            error: io::Error::from_raw_os_error(rustix::io::Errno::BADF.raw_os_error()),
            suppressed: 9,
        }
    });
    let mut server = Server {
        task,
        requests,
        address: "127.0.0.1:0".parse().unwrap(),
    };
    assert!(server.next().await.is_none());
    server.log_failure().await;
    let lines = capture.lines("HTTP listener stopped");
    assert_eq!(lines.len(), 1);
    assert!(lines[0].contains("ERROR") && lines[0].contains("suppressed=9"));
    assert!(
        lines[0].contains(
            &io::Error::from_raw_os_error(rustix::io::Errno::BADF.raw_os_error()).to_string()
        )
    );
}
