use std::sync::Arc;

use bytes::Bytes;
use quinn::VarInt;
use tokio::task::JoinHandle;

use crate::QuicConn;
use crate::path_watch::PathWatch;

/// Hands a connection's datagrams to the UDP sessions they belong to.
pub trait DatagramHub: Send + Sync + 'static {
    fn dispatch(&self, datagram: &Bytes);

    /// Ends every session. Runs when the connection stops yielding datagrams and again when
    /// the `SharedConn` drops, so a second call must be harmless.
    fn close_all(&self);
}

/// A QUIC connection a node shares among its streams and UDP sessions, with the task that
/// reads its datagrams into the hub. Dropping it ends that task and the hub's sessions.
pub struct SharedConn<H: DatagramHub> {
    pub quic: QuicConn,
    pub hub: Arc<H>,
    reader: JoinHandle<()>,
    path: Arc<PathWatch>,
}

impl<H: DatagramHub> SharedConn<H> {
    pub fn new(quic: QuicConn, hub: H) -> Self {
        let hub = Arc::new(hub);
        let reader = {
            let (conn, hub) = (quic.conn.clone(), hub.clone());
            quic.tasks.spawn(async move {
                while let Ok(datagram) = conn.read_datagram().await {
                    hub.dispatch(&datagram);
                }
                hub.close_all();
            })
        };
        let path = PathWatch::start(&quic.conn, &quic.tasks);
        SharedConn {
            quic,
            hub,
            reader,
            path,
        }
    }

    pub fn alive(&self) -> bool {
        self.path.usable()
    }

    /// See [`PathWatch::used`].
    pub fn used(&self) {
        self.path.used();
    }

    /// See [`PathWatch::set_aside`].
    pub fn set_aside(&self) {
        self.path.set_aside();
    }

    pub fn close(&self) {
        self.quic.conn.close(VarInt::from_u32(0), b"");
    }
}

impl<H: DatagramHub> Drop for SharedConn<H> {
    fn drop(&mut self) {
        self.reader.abort();
        self.hub.close_all();
    }
}
