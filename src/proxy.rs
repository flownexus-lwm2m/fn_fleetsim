// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

//! Payload-agnostic per-endpoint UDP fault proxy (M2c-2).
//!
//! Forwards UDP datagrams bidirectionally between each `native_sim` endpoint and
//! the LwM2M server without inspecting payload bytes (transparent to both plain
//! CoAP and DTLS 1.2 + Connection ID). Supports deterministic packet loss,
//! latency/jitter, blackout, and upstream source-port rebinding.

use crate::config::parse_server_uri;
use crate::error::FleetSimError;
use crate::faults::{FaultEngine, PacketAction};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, watch, Mutex, RwLock};
use tokio::task::JoinHandle;
use tokio::time::sleep;

/// Snapshot of aggregate UDP proxy counters exposed on `/status` and `/metrics`.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProxyStats {
    pub packets_forwarded: u64,
    pub packets_dropped: u64,
    pub packets_delayed: u64,
    pub port_rebinds: u64,
}

#[derive(Default)]
struct ProxyCounters {
    packets_forwarded: AtomicU64,
    packets_dropped: AtomicU64,
    packets_delayed: AtomicU64,
    port_rebinds: AtomicU64,
}

struct EndpointProxyHandle {
    local_port: u16,
    rebind_tx: mpsc::UnboundedSender<tokio::sync::oneshot::Sender<(u16, u16)>>,
}

/// Manages one local UDP listener + one dedicated upstream UDP socket per endpoint.
pub struct UdpFaultProxy {
    upstream_addr: SocketAddr,
    fault_engine: FaultEngine,
    counters: Arc<ProxyCounters>,
    endpoints: RwLock<HashMap<String, EndpointProxyHandle>>,
    shutdown_tx: watch::Sender<bool>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl UdpFaultProxy {
    /// Resolve `server_uri` to an IPv4 upstream `SocketAddr` and create a proxy instance.
    pub async fn for_server_uri(
        server_uri: &str,
        fault_engine: FaultEngine,
    ) -> Result<Self, FleetSimError> {
        let parsed = parse_server_uri(server_uri)?;
        let addrs = tokio::net::lookup_host((parsed.host.as_str(), parsed.port))
            .await
            .map_err(|source| FleetSimError::DnsResolution {
                host: parsed.host.clone(),
                source,
            })?;
        let found = addrs.into_iter().find(|a| a.is_ipv4());
        let upstream_addr = found.ok_or_else(|| FleetSimError::DnsResolution {
            host: parsed.host,
            source: std::io::Error::new(
                std::io::ErrorKind::AddrNotAvailable,
                "no IPv4 address found for UDP proxy upstream",
            ),
        })?;
        Ok(Self::new(upstream_addr, fault_engine))
    }

    /// Create a proxy targeting an explicit upstream `SocketAddr`.
    pub fn new(upstream_addr: SocketAddr, fault_engine: FaultEngine) -> Self {
        let (shutdown_tx, _) = watch::channel(false);
        Self {
            upstream_addr,
            fault_engine,
            counters: Arc::new(ProxyCounters::new()),
            endpoints: RwLock::new(HashMap::new()),
            shutdown_tx,
            tasks: Mutex::new(Vec::new()),
        }
    }

    /// Register (or return existing) local UDP proxy port for `endpoint`.
    pub async fn register_endpoint(&self, endpoint: &str) -> Result<u16, FleetSimError> {
        if let Some(existing) = self.endpoints.read().await.get(endpoint) {
            return Ok(existing.local_port);
        }

        let local_sock = Arc::new(UdpSocket::bind("127.0.0.1:0").await?);
        let local_port = local_sock.local_addr()?.port();
        let bind_upstream = if self.upstream_addr.ip().is_loopback() {
            "127.0.0.1:0"
        } else {
            "0.0.0.0:0"
        };
        let upstream_sock = Arc::new(UdpSocket::bind(bind_upstream).await?);

        let (rebind_tx, rebind_rx) = mpsc::unbounded_channel();
        let handle = spawn_endpoint_proxy(
            endpoint.to_string(),
            local_sock,
            upstream_sock,
            bind_upstream,
            self.upstream_addr,
            self.fault_engine.clone(),
            Arc::clone(&self.counters),
            rebind_rx,
            self.shutdown_tx.subscribe(),
        );

        self.endpoints.write().await.insert(
            endpoint.to_string(),
            EndpointProxyHandle {
                local_port,
                rebind_tx,
            },
        );
        self.tasks.lock().await.push(handle);
        Ok(local_port)
    }

    /// Trigger an upstream UDP source-port rebind for `endpoint` (`source_port_change` fault),
    /// returning `Some((old_port, new_port))` on success (B53).
    pub async fn rebind_endpoint(&self, endpoint: &str) -> Option<(u16, u16)> {
        let tx = self
            .endpoints
            .read()
            .await
            .get(endpoint)
            .map(|ep| ep.rebind_tx.clone())?;
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        tx.send(reply_tx).ok()?;
        reply_rx.await.ok()
    }

    /// Return current aggregate proxy packet/rebind counters.
    pub fn stats(&self) -> ProxyStats {
        ProxyStats {
            packets_forwarded: self.counters.packets_forwarded.load(Ordering::Acquire),
            packets_dropped: self.counters.packets_dropped.load(Ordering::Acquire),
            packets_delayed: self.counters.packets_delayed.load(Ordering::Acquire),
            port_rebinds: self.counters.port_rebinds.load(Ordering::Acquire),
        }
    }

    /// Shut down all per-endpoint proxy tasks cleanly.
    pub async fn stop_all(&self) {
        let _ = self.shutdown_tx.send(true);
        let mut guard = self.tasks.lock().await;
        for task in guard.drain(..) {
            let _ = task.await;
        }
    }
}

impl ProxyCounters {
    fn new() -> Self {
        Self::default()
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_endpoint_proxy(
    endpoint: String,
    local_sock: Arc<UdpSocket>,
    mut upstream_sock: Arc<UdpSocket>,
    bind_upstream: &'static str,
    upstream_addr: SocketAddr,
    fault_engine: FaultEngine,
    counters: Arc<ProxyCounters>,
    mut rebind_rx: mpsc::UnboundedReceiver<tokio::sync::oneshot::Sender<(u16, u16)>>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut local_buf = vec![0u8; 65535];
        let mut upstream_buf = vec![0u8; 65535];
        let mut client_addr: Option<SocketAddr> = None;
        let mut uplink_seq: u64 = 0;
        let mut downlink_seq: u64 = 0;

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                cmd = rebind_rx.recv() => {
                    let Some(reply_tx) = cmd else {
                        break;
                    };
                    let old_port = upstream_sock.local_addr().map(|a| a.port()).unwrap_or(0);
                    if let Ok(fresh) = UdpSocket::bind(bind_upstream).await {
                        let new_port = fresh.local_addr().map(|a| a.port()).unwrap_or(0);
                        upstream_sock = Arc::new(fresh);
                        counters.port_rebinds.fetch_add(1, Ordering::AcqRel);
                        let _ = reply_tx.send((old_port, new_port));
                    }
                }
                res = local_sock.recv_from(&mut local_buf) => {
                    let Ok((n, src)) = res else {
                        break;
                    };
                    client_addr = Some(src);
                    let seq = uplink_seq;
                    uplink_seq = uplink_seq.wrapping_add(1);
                    let action = fault_engine.evaluate_packet(&endpoint, true, seq);
                    dispatch_packet(
                        action,
                        &local_buf[..n],
                        Arc::clone(&upstream_sock),
                        upstream_addr,
                        Arc::clone(&counters),
                        fault_engine.clone(),
                        endpoint.clone(),
                        true,
                    )
                    .await;
                }
                res = upstream_sock.recv_from(&mut upstream_buf) => {
                    let Ok((n, src)) = res else {
                        continue;
                    };
                    // B59: Accept downlink packets ONLY from the configured upstream server address.
                    if src != upstream_addr {
                        continue;
                    }
                    let Some(dst) = client_addr else {
                        continue;
                    };
                    let seq = downlink_seq;
                    downlink_seq = downlink_seq.wrapping_add(1);
                    let action = fault_engine.evaluate_packet(&endpoint, false, seq);
                    dispatch_packet(
                        action,
                        &upstream_buf[..n],
                        Arc::clone(&local_sock),
                        dst,
                        Arc::clone(&counters),
                        fault_engine.clone(),
                        endpoint.clone(),
                        false,
                    )
                    .await;
                }
            }
        }
    })
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_packet(
    action: PacketAction,
    payload: &[u8],
    sock: Arc<UdpSocket>,
    dst: SocketAddr,
    counters: Arc<ProxyCounters>,
    fault_engine: FaultEngine,
    endpoint: String,
    is_uplink: bool,
) {
    match action {
        PacketAction::Drop => {
            counters.packets_dropped.fetch_add(1, Ordering::AcqRel);
        }
        PacketAction::Forward => {
            if sock.send_to(payload, dst).await.is_ok() {
                counters.packets_forwarded.fetch_add(1, Ordering::AcqRel);
            }
        }
        PacketAction::Delay(dur) => {
            counters.packets_delayed.fetch_add(1, Ordering::AcqRel);
            let data = payload.to_vec();
            tokio::spawn(async move {
                sleep(dur).await;
                // B58: Re-check blackout before delivering delayed packet.
                if fault_engine.is_blackout(&endpoint, is_uplink) {
                    counters.packets_dropped.fetch_add(1, Ordering::AcqRel);
                    return;
                }
                if sock.send_to(&data, dst).await.is_ok() {
                    counters.packets_forwarded.fetch_add(1, Ordering::AcqRel);
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{DeviceMode, EndpointSnapshot};
    use crate::events::EventLog;
    use crate::faults::{FaultKind, FaultSelector, FaultSpec, TrafficDirection};
    use std::collections::BTreeMap;
    use std::time::{Duration, Instant};
    use tokio::time::timeout;

    fn one_snapshot(ep: &str) -> Vec<EndpointSnapshot> {
        vec![EndpointSnapshot {
            endpoint: ep.to_string(),
            mode: DeviceMode::U,
            cohort: "default".to_string(),
            tags: BTreeMap::new(),
            starting: false,
            alive: true,
            registered: true,
            net_down: false,
            fw_version: "1.0.0".to_string(),
            fota_reboots: 0,
            crashes: 0,
            telemetry_sent: 0,
            telemetry_failed: 0,
            telemetry_queued: 0,
            telemetry_acked: 0,
            telemetry_rejected: 0,
            telemetry_timed_out: 0,
            last_ack_at: None,
        }]
    }

    #[tokio::test]
    async fn udp_proxy_forwards_drops_delays_and_rebinds_source_port() {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let server_addr = server.local_addr().unwrap();

        let engine = FaultEngine::new(42, EventLog::noop());
        let proxy = UdpFaultProxy::new(server_addr, engine.clone());
        let proxy_port = proxy.register_endpoint("sim-01").await.unwrap();
        let proxy_addr: SocketAddr = format!("127.0.0.1:{proxy_port}").parse().unwrap();

        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut buf = [0u8; 128];

        // 1. Transparent bidirectional forwarding.
        client.send_to(b"hello", proxy_addr).await.unwrap();
        let (n, peer1) = timeout(Duration::from_secs(2), server.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf[..n], b"hello");

        server.send_to(b"world", peer1).await.unwrap();
        let (n, _) = timeout(Duration::from_secs(2), client.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf[..n], b"world");

        // 2. Source port change: upstream source port must change!
        let (old_p, new_p) = proxy.rebind_endpoint("sim-01").await.unwrap();
        assert_ne!(old_p, new_p);
        client.send_to(b"after-rebind", proxy_addr).await.unwrap();
        let (n, peer2) = timeout(Duration::from_secs(2), server.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf[..n], b"after-rebind");
        assert_ne!(
            peer1.port(),
            peer2.port(),
            "expected upstream UDP source port to change after rebind"
        );
        assert_eq!(proxy.stats().port_rebinds, 1);

        // 2b. B59: Packets from an unrelated UDP sender to the upstream socket must be ignored.
        let rogue = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        rogue.send_to(b"spoofed", peer2).await.unwrap();
        assert!(
            timeout(Duration::from_millis(100), client.recv_from(&mut buf))
                .await
                .is_err()
        );

        // 3. Blackout drops 100% of uplink packets.
        engine
            .add_fault(
                FaultSpec {
                    id: Some("blk".into()),
                    kind: FaultKind::Blackout {
                        direction: TrafficDirection::Uplink,
                    },
                    selector: FaultSelector::default(),
                    delay_seconds: None,
                    duration_seconds: None,
                    start_tick: None,
                    duration_ticks: None,
                    allow_empty: false,
                },
                &one_snapshot("sim-01"),
            )
            .unwrap();
        client.send_to(b"dropped", proxy_addr).await.unwrap();
        assert!(
            timeout(Duration::from_millis(120), server.recv_from(&mut buf))
                .await
                .is_err()
        );
        assert!(proxy.stats().packets_dropped >= 1);
        engine.remove_fault("blk");

        // 4. Latency delays packets.
        engine
            .add_fault(
                FaultSpec {
                    id: Some("lat".into()),
                    kind: FaultKind::Latency {
                        delay_ms: 80,
                        jitter_ms: 0,
                        direction: TrafficDirection::Uplink,
                    },
                    selector: FaultSelector::default(),
                    delay_seconds: None,
                    duration_seconds: None,
                    start_tick: None,
                    duration_ticks: None,
                    allow_empty: false,
                },
                &one_snapshot("sim-01"),
            )
            .unwrap();
        let t0 = Instant::now();
        client.send_to(b"slow", proxy_addr).await.unwrap();
        let (n, _) = timeout(Duration::from_secs(2), server.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf[..n], b"slow");
        assert!(t0.elapsed() >= Duration::from_millis(65));
        assert!(proxy.stats().packets_delayed >= 1);

        proxy.stop_all().await;
    }
}
