//! Transactional snapshot owner and bounded network driver.
use super::{
    session::{MqttSession, SessionError},
    transport::{Egress, Ingress},
};
use crate::{
    config::{Snapshot, brokers::Broker, secret::Secret, tls::Tls},
    route::router::{Router, RouterError},
};
use std::{
    collections::BTreeMap,
    future::{Future, poll_fn},
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

/// Local setup errors; network failures never escape the running service.
#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    /// Invalid routing plan.
    #[error(transparent)]
    Router(#[from] RouterError),
    /// Invalid local TLS material.
    #[error(transparent)]
    Session(#[from] SessionError),
    /// TLS file changed or disappeared during reload preparation.
    #[error("broker {0}: tls: cannot read reload identity material")]
    Material(String),
}

/// Owns one immutable snapshot, one transport per planned session, and all queues.
pub struct Runtime {
    snapshot: Arc<Snapshot>,
    instance: String,
    router: Router,
    sessions: Vec<MqttSession>,
    material: Vec<zeroize::Zeroizing<Vec<Vec<u8>>>>,
    next_id: u64,
    topic_limit: Option<usize>,
}
impl Runtime {
    /// Compatibility constructor; production passes an Arc with `from_snapshot`.
    /// # Errors
    /// Invalid plan or local TLS material.
    pub fn new(snapshot: &Snapshot, instance: &str) -> Result<Self, RuntimeError> {
        Self::from_snapshot(Arc::new(snapshot.clone()), instance)
    }
    /// Prepare every session without opening sockets. All failures precede any
    /// modification of a running runtime, including TLS material validation.
    /// # Errors
    /// Invalid plan or local TLS material.
    pub fn from_snapshot(snapshot: Arc<Snapshot>, instance: &str) -> Result<Self, RuntimeError> {
        Self::with_topic_limit(snapshot, instance, None)
    }
    /// Prepare a runtime with an optional rewritten-topic byte cap, kept on reload.
    /// # Errors
    /// Invalid plan or local TLS material.
    pub fn with_topic_limit(
        snapshot: Arc<Snapshot>,
        instance: &str,
        topic_limit: Option<usize>,
    ) -> Result<Self, RuntimeError> {
        let router = Router::new(&snapshot, instance, topic_limit)?;
        let sessions = router
            .plan()
            .sessions
            .iter()
            .map(|s| MqttSession::new(&snapshot.brokers[s.broker_index], s))
            .collect::<Result<_, _>>()?;
        let material = snapshot
            .brokers
            .iter()
            .map(tls_material)
            .collect::<Result<_, _>>()?;
        Ok(Self {
            snapshot,
            instance: instance.to_owned(),
            router,
            sessions,
            material,
            next_id: 0,
            topic_limit,
        })
    }
    /// Current snapshot; clones retain the previous immutable configuration.
    #[must_use]
    pub fn snapshot(&self) -> &Arc<Snapshot> {
        &self.snapshot
    }
    /// Single routing/counter registry.
    #[must_use]
    pub fn router(&self) -> &Router {
        &self.router
    }
    /// Reset live counters without affecting queues or connections.
    pub fn reset_stats(&mut self) {
        self.router.reset_stats();
    }
    /// Restore a completed interval without modifying live event counters.
    pub fn restore_history(&mut self, report: crate::status::Report) {
        self.router.restore_history(report);
    }
    /// Connected broker entries, not individual unique sessions.
    #[must_use]
    pub fn broker_status(&self) -> (usize, usize) {
        let connected = self
            .snapshot
            .brokers
            .iter()
            .filter(|b| {
                let indices: Vec<_> = self
                    .router
                    .plan()
                    .sessions
                    .iter()
                    .enumerate()
                    .filter(|(_, s)| s.broker == b.name)
                    .map(|(i, _)| i)
                    .collect();
                !indices.is_empty() && indices.iter().all(|i| self.sessions[*i].ready())
            })
            .count();
        (connected, self.snapshot.brokers.len())
    }
    /// Atomically prepare then reconcile a validated snapshot. Removed sessions
    /// drain under their old policy; unchanged transports are moved, never reset.
    /// # Errors
    /// Preparation failure leaves all live state untouched.
    pub async fn reload(
        &mut self,
        snapshot: Arc<Snapshot>,
        timeout: Duration,
    ) -> Result<(), RuntimeError> {
        let mut next = Self::with_topic_limit(snapshot, &self.instance, self.topic_limit)?;
        let old_keys: BTreeMap<_, _> = self
            .router
            .plan()
            .sessions
            .iter()
            .enumerate()
            .map(|(i, s)| (s.key.clone(), i))
            .collect();
        let removed: Vec<_> = self
            .router
            .plan()
            .sessions
            .iter()
            .enumerate()
            .filter(|(_, s)| !next.router.plan().sessions.iter().any(|n| n.key == s.key))
            .map(|(i, _)| i)
            .collect();
        let mut keep = Vec::new();
        let mut replace = Vec::new();
        for (new_index, new) in next.router.plan().sessions.iter().enumerate() {
            if let Some(&old_index) = old_keys.get(&new.key) {
                let old = &self.router.plan().sessions[old_index];
                if old.endpoint == new.endpoint
                    && self.snapshot.brokers[old.broker_index].max_packet_bytes
                        == next.snapshot.brokers[new.broker_index].max_packet_bytes
                    && old.client_id == new.client_id
                    && same_credentials(
                        &self.snapshot.brokers[old.broker_index],
                        &next.snapshot.brokers[new.broker_index],
                    )
                    && self.snapshot.brokers[old.broker_index].tls
                        == next.snapshot.brokers[new.broker_index].tls
                    && self.material[old.broker_index] == next.material[new.broker_index]
                {
                    keep.push((new_index, old_index));
                } else {
                    replace.push(old_index);
                }
            }
        }
        self.drain_selected(&removed, timeout).await?;
        let mut closing = removed;
        closing.extend(replace);
        self.close_selected(&closing).await?;
        for (new_index, old_index) in keep {
            std::mem::swap(&mut next.sessions[new_index], &mut self.sessions[old_index]);
            next.sessions[new_index].update_filters(&next.router.plan().sessions[new_index]);
        }
        next.router.inherit(&mut self.router);
        next.next_id = self.next_id;
        *self = next;
        tracing::info!(
            sessions = self.sessions.len(),
            "configuration reloaded; snapshot swapped"
        );
        Ok(())
    }
    /// Poll transports and normal routing. Broker outages remain local.
    /// # Errors
    /// Internal plan/transport mismatch.
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Result<Option<Duration>, RouterError> {
        self.network(cx, None)?;
        let mut transports: Vec<&mut dyn Egress> = self
            .sessions
            .iter_mut()
            .map(|s| s as &mut dyn Egress)
            .collect();
        Ok(self.router.drive(&mut transports, cx)?.next_poll)
    }
    fn network(
        &mut self,
        cx: &mut Context<'_>,
        draining: Option<&[usize]>,
    ) -> Result<(), RouterError> {
        for (index, session) in self.sessions.iter_mut().enumerate() {
            // A removal drain must not consume (and discard) traffic belonging
            // to surviving sessions. Their pending network futures stay owned.
            if draining.is_some_and(|selected| !selected.contains(&index)) {
                continue;
            }
            for _ in 0..64 {
                let result = session.poll_receive(cx);
                if session.ready() {
                    self.router.connected(index)?;
                }
                match result {
                    Poll::Ready(Ok(Some(message))) => {
                        if draining.is_none() {
                            self.router.receive(index, self.next_id, message)?;
                            self.next_id = self.next_id.wrapping_add(1);
                        }
                        cx.waker().wake_by_ref();
                    }
                    Poll::Ready(Err(error)) => {
                        if error == super::transport::TransportError::ProtocolError {
                            self.router.protocol_error(index);
                        }
                        self.router.disconnected(index, session)?;
                        break;
                    }
                    _ => break,
                }
            }
        }
        Ok(())
    }
    async fn drain_selected(
        &mut self,
        selected: &[usize],
        timeout: Duration,
    ) -> Result<u64, RouterError> {
        if selected.is_empty() {
            return Ok(0);
        }
        let mut timer = Box::pin(tokio::time::sleep(Duration::ZERO));
        let mut deadline = Box::pin(tokio::time::sleep(timeout));
        poll_fn(|cx| {
            if deadline.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Ok::<(), RouterError>(()));
            }
            self.network(cx, Some(selected))?;
            let mut transports: Vec<&mut dyn Egress> = self
                .sessions
                .iter_mut()
                .map(|s| s as &mut dyn Egress)
                .collect();
            let progress = self.router.drain(selected, &mut transports, cx)?;
            if selected
                .iter()
                .all(|i| self.router.stats().sessions[*i].egress_queue_depth == 0)
            {
                return Poll::Ready(Ok(()));
            }
            arm_timer(&mut timer, progress.next_poll, cx);
            Poll::Pending
        })
        .await?;
        Ok(self.router.discard(selected))
    }
    async fn close_selected(&mut self, selected: &[usize]) -> Result<(), RouterError> {
        // Separate small grace for wire DISCONNECT; never unbounded on a dead peer.
        let closed = tokio::time::timeout(
            Duration::from_millis(250),
            poll_fn(|cx| {
                let mut done = true;
                for &i in selected {
                    done &= self.sessions[i].poll_close(cx).is_ready();
                }
                if done { Poll::Ready(()) } else { Poll::Pending }
            }),
        )
        .await
        .is_ok();
        if !closed {
            tracing::warn!("MQTT disconnect grace expired; closing sockets");
        }
        for &i in selected {
            self.router.disconnected(i, &mut self.sessions[i])?;
        }
        Ok(())
    }
    /// Stop accepting, drain egress with the existing limiter, count leftovers,
    /// flush admitted packets and send DISCONNECT. Network failure is not fatal.
    /// # Errors
    /// Internal plan/transport mismatch.
    pub async fn shutdown(&mut self, timeout: Duration) -> Result<u64, RouterError> {
        tracing::info!("shutdown started; ingress admission stopped");
        let selected: Vec<_> = (0..self.sessions.len()).collect();
        let dropped = self.drain_selected(&selected, timeout).await?;
        self.close_selected(&selected).await?;
        self.sessions.clear();
        tracing::info!(dropped, "shutdown complete");
        Ok(dropped)
    }
    /// Drive until cancelled by the lifecycle owner.
    /// # Errors
    /// Internal plan/transport mismatch.
    pub async fn run(&mut self) -> Result<(), RouterError> {
        let mut timer = Box::pin(tokio::time::sleep(Duration::ZERO));
        poll_fn(|cx| {
            let delay = self.poll(cx)?;
            arm_timer(&mut timer, delay, cx);
            Poll::Pending
        })
        .await
    }
}
fn arm_timer(
    timer: &mut std::pin::Pin<Box<tokio::time::Sleep>>,
    delay: Option<Duration>,
    cx: &mut Context<'_>,
) {
    let expired = timer.as_mut().poll(cx).is_ready();
    let deadline = tokio::time::Instant::now() + delay.unwrap_or(Duration::from_secs(3600));
    if expired || deadline < timer.deadline() {
        timer.as_mut().reset(deadline);
    }
    let _ = timer.as_mut().poll(cx);
}
fn same_credentials(a: &Broker, b: &Broker) -> bool {
    a.username.as_ref().map(Secret::expose) == b.username.as_ref().map(Secret::expose)
        && a.password.as_ref().map(Secret::expose) == b.password.as_ref().map(Secret::expose)
}
fn tls_material(broker: &Broker) -> Result<zeroize::Zeroizing<Vec<Vec<u8>>>, RuntimeError> {
    let mut bytes = zeroize::Zeroizing::new(Vec::new());
    if let Some(Tls::Options(options)) = &broker.tls {
        for path in [&options.ca_file, &options.client_cert, &options.client_key]
            .into_iter()
            .flatten()
        {
            bytes.push(
                std::fs::read(path).map_err(|_| RuntimeError::Material(broker.name.clone()))?,
            );
        }
    }
    Ok(bytes)
}
