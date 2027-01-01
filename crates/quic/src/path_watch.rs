use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use concord_common::Tasks;
use quinn::VarInt;
use tokio::sync::Notify;
use tokio::time::Instant;

const SILENT: Duration = Duration::from_secs(3);
const SILENT_RTTS: u32 = 9;
const DEAD: Duration = Duration::from_secs(10);

/// Whether the peer of a shared connection still answers. QUIC itself gives up only after the
/// idle timeout, and until then every stream opened on a path the device has left waits it out.
pub struct PathWatch {
    conn: quinn::Connection,
    aside: AtomicBool,
    used: Notify,
}

impl PathWatch {
    /// Watches `conn` until it closes: a PING goes with what is newly put on it, and nothing read
    /// for [`SILENT`] after one takes it out of use for more, for [`DEAD`] closes it.
    pub fn start(conn: &quinn::Connection, tasks: &Tasks) -> Arc<PathWatch> {
        let watch = Arc::new(PathWatch {
            conn: conn.clone(),
            aside: AtomicBool::new(false),
            used: Notify::new(),
        });
        let held = watch.clone();
        tasks.spawn(async move { held.run().await });
        watch
    }

    /// Open, and neither set aside nor silent: new streams may go on it.
    pub fn usable(&self) -> bool {
        self.conn.close_reason().is_none() && !self.aside.load(Ordering::Relaxed)
    }

    /// Something new was just put on the connection: see whether the peer answers.
    pub fn used(&self) {
        self.used.notify_one();
    }

    /// The device's network may have changed: new streams go to another connection, and those on
    /// this one stay if the peer answers.
    pub fn set_aside(&self) {
        self.aside.store(true, Ordering::Relaxed);
        self.used.notify_one();
    }

    async fn run(&self) {
        loop {
            tokio::select! {
                _ = self.conn.closed() => return,
                () = self.used.notified() => {}
            }
            if !self.answers().await {
                self.conn.close(VarInt::from_u32(0), b"");
                return;
            }
        }
    }

    async fn answers(&self) -> bool {
        let heard = || self.conn.stats().udp_rx.datagrams;
        let before = heard();
        self.conn.ping();
        let silent = SILENT.max(self.conn.rtt() * SILENT_RTTS);
        let wait = tokio::time::sleep(silent);
        tokio::pin!(wait);
        let mut used_again = false;
        loop {
            tokio::select! {
                _ = self.conn.closed() => return true,
                () = &mut wait => break,
                () = self.used.notified() => {
                    used_again = true;
                    if heard() != before {
                        break;
                    }
                }
            }
        }
        if heard() != before {
            if used_again {
                self.used.notify_one();
            }
            return true;
        }
        self.aside.store(true, Ordering::Relaxed);
        // QUIC's own probes back off past this wait, so a path that comes back would go unnoticed.
        let end = Instant::now() + DEAD.saturating_sub(silent).max(silent);
        while heard() == before {
            if Instant::now() >= end {
                return false;
            }
            self.conn.ping();
            let next = end.min(Instant::now() + silent);
            if tokio::time::timeout_at(next, self.conn.closed())
                .await
                .is_ok()
            {
                return true;
            }
        }
        true
    }
}

#[cfg(test)]
#[allow(
    clippy::disallowed_methods,
    reason = "the tests talk over loopback sockets"
)]
mod tests {
    use std::io::{self, IoSliceMut};
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use quinn::udp::{RecvMeta, Transmit};
    use quinn::{AsyncUdpSocket, Endpoint, Runtime, UdpPoller};

    use super::*;

    /// A socket that loses what it sends and is sent while `cut`.
    #[derive(Debug)]
    struct Cut(Arc<dyn AsyncUdpSocket>, Arc<AtomicBool>);

    impl AsyncUdpSocket for Cut {
        fn create_io_poller(self: Arc<Self>) -> Pin<Box<dyn UdpPoller>> {
            self.0.clone().create_io_poller()
        }

        fn try_send(&self, transmit: &Transmit<'_>) -> io::Result<()> {
            if self.1.load(Ordering::Relaxed) {
                return Ok(());
            }
            self.0.try_send(transmit)
        }

        fn poll_recv(
            &self,
            cx: &mut Context<'_>,
            bufs: &mut [IoSliceMut<'_>],
            meta: &mut [RecvMeta],
        ) -> Poll<io::Result<usize>> {
            loop {
                let read = std::task::ready!(self.0.poll_recv(cx, bufs, meta));
                if read.is_err() || !self.1.load(Ordering::Relaxed) {
                    return Poll::Ready(read);
                }
            }
        }

        fn local_addr(&self) -> io::Result<std::net::SocketAddr> {
            self.0.local_addr()
        }
    }

    struct Watched {
        conn: quinn::Connection,
        watch: Arc<PathWatch>,
        cut: Arc<AtomicBool>,
        _server: Endpoint,
    }

    impl Watched {
        /// A connection whose server echoes every stream.
        async fn new() -> Watched {
            let (server, client) = crate::release::tests::tls();
            let endpoint = Endpoint::server(server, "127.0.0.1:0".parse().unwrap()).unwrap();
            let addr = endpoint.local_addr().unwrap();
            let accepting = endpoint.clone();
            tokio::spawn(async move {
                let conn = accepting.accept().await.unwrap().await.unwrap();
                while let Ok((mut send, mut recv)) = conn.accept_bi().await {
                    tokio::spawn(async move { tokio::io::copy(&mut recv, &mut send).await });
                }
            });
            let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            let cut = Arc::new(AtomicBool::new(false));
            let socket = Cut(
                quinn::TokioRuntime.wrap_udp_socket(socket).unwrap(),
                cut.clone(),
            );
            let peer = Endpoint::new_with_abstract_socket(
                quinn::EndpointConfig::default(),
                None,
                Arc::new(socket),
                Arc::new(quinn::TokioRuntime),
            )
            .unwrap();
            let conn = peer.connect_with(client, addr, "localhost").unwrap();
            let conn = conn.await.unwrap();
            let tasks = Tasks::current(Default::default(), Default::default());
            Watched {
                watch: PathWatch::start(&conn, &tasks),
                conn,
                cut,
                _server: endpoint,
            }
        }

        async fn open(&self) -> (quinn::SendStream, quinn::RecvStream) {
            let (mut send, recv) = self.conn.open_bi().await.unwrap();
            self.watch.used();
            send.write_all(b"ping").await.unwrap();
            (send, recv)
        }

        async fn open_for(&self, wait: Duration) -> bool {
            tokio::time::timeout(wait, self.conn.closed())
                .await
                .is_err()
        }
    }

    #[tokio::test]
    async fn a_path_gone_silent_takes_no_new_streams_and_then_closes() {
        let watched = Watched::new().await;
        watched.cut.store(true, Ordering::Relaxed);
        let _waiting = watched.open().await;
        assert!(watched.open_for(Duration::from_secs(2)).await);
        assert!(watched.watch.usable(), "given up on too early");
        assert!(watched.open_for(Duration::from_secs(4)).await);
        assert!(!watched.watch.usable());
        assert!(!watched.open_for(Duration::from_secs(8)).await);
    }

    #[tokio::test]
    async fn a_stream_outlives_a_short_outage() {
        let watched = Watched::new().await;
        watched.cut.store(true, Ordering::Relaxed);
        let (_send, mut recv) = watched.open().await;
        assert!(watched.open_for(Duration::from_secs(6)).await);
        watched.cut.store(false, Ordering::Relaxed);
        let mut answer = [0; 4];
        tokio::time::timeout(Duration::from_secs(10), recv.read_exact(&mut answer))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&answer, b"ping");
        assert!(watched.open_for(Duration::from_secs(5)).await);
    }

    #[tokio::test]
    async fn set_aside_a_live_connection_keeps_its_streams() {
        let watched = Watched::new().await;
        let (mut send, mut recv) = watched.open().await;
        watched.watch.set_aside();
        assert!(!watched.watch.usable());
        assert!(watched.open_for(Duration::from_secs(13)).await);
        send.write_all(b"more").await.unwrap();
        let mut answer = [0; 8];
        recv.read_exact(&mut answer).await.unwrap();
        assert_eq!(&answer, b"pingmore");
    }

    #[tokio::test]
    async fn set_aside_a_dead_connection_closes_though_nothing_else_is_sent() {
        let watched = Watched::new().await;
        watched.cut.store(true, Ordering::Relaxed);
        watched.watch.set_aside();
        assert!(!watched.open_for(Duration::from_secs(14)).await);
    }

    #[tokio::test]
    async fn an_idle_connection_stays_in_use() {
        let watched = Watched::new().await;
        assert!(watched.open_for(Duration::from_secs(12)).await);
        assert!(watched.watch.usable());
    }
}
