//! QUIC loopback doubles shared by the client's and the node's tests: a
//! relay-free loopback endpoint, and the unread-backlog check every pull
//! transport config must pass.

use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;

use anyhow::Context as _;
use iroh::endpoint::{Connection, QuicTransportConfig, presets};
use iroh::{Endpoint, EndpointAddr, RelayMode};
use tokio::sync::oneshot;

/// Bind an endpoint on 127.0.0.1 with relays off, returning it and a dialable
/// address. `transport`, when set, replaces iroh's default transport config.
///
/// # Errors
///
/// The bind failing, or the endpoint holding no IPv4 socket.
pub async fn loopback_endpoint(
    alpns: Vec<Vec<u8>>,
    transport: Option<QuicTransportConfig>,
) -> anyhow::Result<(Endpoint, EndpointAddr)> {
    let mut builder = Endpoint::builder(presets::Minimal)
        .alpns(alpns)
        .relay_mode(RelayMode::Disabled);
    if let Some(transport) = transport {
        builder = builder.transport_config(transport);
    }
    let ep = builder
        .bind_addr(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0))
        .context("loopback bind address")?
        .bind()
        .await
        .context("bind loopback endpoint")?;
    let socket = ep
        .bound_sockets()
        .into_iter()
        .find(SocketAddr::is_ipv4)
        .context("an IPv4 bound socket")?;
    let addr = EndpointAddr::new(ep.id()).with_ip_addr(socket);
    Ok((ep, addr))
}

/// The payload byte at each offset of [`assert_unread_backlog_survives`]: a
/// position-dependent pattern, so a reordered or duplicated chunk does not
/// read back as the payload.
fn backlog_pattern() -> impl Iterator<Item = u8> {
    (0..=250u8).cycle()
}

/// A puller may fall behind its upstream by up to its stream receive window:
/// the upstream legitimately sends that far ahead of the reads on paid credit
/// (ADR 003 § Credit Window). An unread, gap-free backlog of the whole window
/// must keep the connection open and deliver every byte, in order, once the
/// reader resumes. A QUIC stack that caps the receive buffers it retains per
/// stream closes such a connection while the backlog is still well inside the
/// window.
///
/// `upstream` accepts the one connection `dial` makes, takes the bi stream the
/// dialer opens, writes `bytes` of payload and finishes the stream. The dialer
/// reads nothing until the upstream sees every byte acknowledged, which puts
/// the whole payload unread in its receive buffer, then reads it back.
///
/// # Errors
///
/// The connection closing with the backlog unread, a read that returns other
/// bytes than were sent, or any step of the exchange failing.
pub async fn assert_unread_backlog_survives(
    upstream: Endpoint,
    dial: impl Future<Output = anyhow::Result<Connection>>,
    bytes: usize,
) -> anyhow::Result<()> {
    let (acked_tx, mut acked_rx) = oneshot::channel::<()>();
    let upstream_task = tokio::spawn(async move {
        let incoming = upstream.accept().await.context("an incoming dial")?;
        let conn = incoming
            .accept()
            .context("accept the dial")?
            .await
            .context("handshake")?;
        let (mut send, mut recv) = conn.accept_bi().await.context("accept_bi")?;
        let mut hello = [0u8; 1];
        recv.read_exact(&mut hello)
            .await
            .context("read the opener")?;
        let payload: Vec<u8> = backlog_pattern().take(bytes).collect();
        send.write_all(&payload)
            .await
            .context("write the payload")?;
        send.finish().context("finish the stream")?;
        // `stopped` yields `None` once the dialer acknowledges every byte of
        // the finished stream. An ACK does not wait for the application to
        // read, so the whole payload now sits unread in the dialer's buffer.
        let stopped = send.stopped().await.context("the stream is acknowledged")?;
        anyhow::ensure!(
            stopped.is_none(),
            "the dialer stopped the stream: {stopped:?}"
        );
        // The dialer drops its receiver only after it has failed.
        let _ = acked_tx.send(());
        // Hold the connection until the dialer closes it.
        conn.closed().await;
        anyhow::Ok(())
    });

    let conn = dial.await?;
    let (mut send, mut recv) = conn.open_bi().await.context("open_bi")?;
    send.write_all(b"x").await.context("write the opener")?;

    // Read nothing until the upstream sees the whole payload acknowledged.
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if let Some(reason) = conn.close_reason() {
                anyhow::bail!("connection closed with an unread backlog: {reason}");
            }
            match acked_rx.try_recv() {
                Ok(()) => return Ok(()),
                Err(oneshot::error::TryRecvError::Empty) => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(oneshot::error::TryRecvError::Closed) => {
                    anyhow::bail!("the upstream ended before the payload was acknowledged");
                }
            }
        }
    })
    .await
    .context("the payload is acknowledged within 60 s")??;

    let body = recv
        .read_to_end(bytes)
        .await
        .context("read the backlog to the end")?;
    anyhow::ensure!(
        body.len() == bytes,
        "read {} bytes of a {bytes}-byte backlog",
        body.len()
    );
    anyhow::ensure!(
        body.iter().copied().eq(backlog_pattern().take(bytes)),
        "the backlog reads back out of order at offset {:?}",
        body.iter()
            .zip(backlog_pattern())
            .position(|(a, b)| *a != b),
    );
    if let Some(reason) = conn.close_reason() {
        anyhow::bail!("connection closed after the backlog was read: {reason}");
    }
    conn.close(0u32.into(), b"done");
    upstream_task.await.context("join the upstream task")?
}
