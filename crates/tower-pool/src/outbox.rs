//! What a session has yet to send to one attached client.
//!
//! A session never waits for a client and never drops one for being slow.
//! Once [`LIMIT`] bytes of output are unsent the client lags: further output
//! is not queued, what is queued is skipped, and the client is sent the whole
//! screen again once it has caught up. A client whose terminal no longer
//! shows what the session holds is brought back the same way.
use std::sync::{
    Arc,
    atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
};
use tokio::sync::mpsc;
use tower_pool_proto::Reply;

const LIMIT: usize = 1024 * 1024;
/// What a notice counts for against [`LIMIT`].
const NOTICE: usize = 256;

pub(crate) enum Out {
    Data(Arc<[u8]>),
    Control(Reply),
    /// Output was dropped. The connection asks the session for the screen.
    Lagged,
}
struct Item {
    out: Out,
    /// What this adds to the queued bytes.
    size: usize,
    /// The number of lags when this was queued. Terminal data from before
    /// the latest lag is skipped: the screen that ends the lag replaces it.
    lags: u64,
}
#[derive(Default)]
struct Shared {
    queued: AtomicUsize,
    lags: AtomicU64,
}
pub(crate) struct Sender {
    tx: mpsc::UnboundedSender<Item>,
    shared: Arc<Shared>,
    lagging: bool,
}
pub(crate) struct Receiver {
    rx: mpsc::UnboundedReceiver<Item>,
    shared: Arc<Shared>,
}
pub(crate) fn channel() -> (Sender, Receiver) {
    let (tx, rx) = mpsc::unbounded_channel();
    let shared = Arc::new(Shared::default());
    (
        Sender {
            tx,
            shared: Arc::clone(&shared),
            lagging: false,
        },
        Receiver { rx, shared },
    )
}
impl Sender {
    fn send(&self, out: Out, size: usize) -> bool {
        self.shared.queued.fetch_add(size, Relaxed);
        self.tx
            .send(Item {
                out,
                size,
                lags: self.shared.lags.load(Relaxed),
            })
            .is_ok()
    }
    fn full(&self) -> bool {
        self.shared.queued.load(Relaxed) >= LIMIT
    }
    /// Queues program output, or starts a lag. Each of these returns false
    /// once the connection is gone.
    pub(crate) fn output(&mut self, bytes: &Arc<[u8]>) -> bool {
        if self.lagging {
            return !self.tx.is_closed();
        }
        if self.full() {
            return self.resync();
        }
        self.send(Out::Data(Arc::clone(bytes)), bytes.len())
    }
    /// Starts a lag: the client needs the screen, not the output queued.
    pub(crate) fn resync(&mut self) -> bool {
        if self.lagging {
            return !self.tx.is_closed();
        }
        self.lagging = true;
        self.shared.lags.fetch_add(1, Relaxed);
        self.send(Out::Lagged, 0)
    }
    /// Queues the whole screen, which ends a lag.
    pub(crate) fn screen(&mut self, bytes: Arc<[u8]>) -> bool {
        self.lagging = false;
        self.send(Out::Data(bytes), 0)
    }
    pub(crate) fn control(&self, reply: Reply) -> bool {
        self.send(Out::Control(reply), 0)
    }
    /// Queues a reply the client can do without, unless it is behind.
    pub(crate) fn notice(&self, reply: Reply) {
        if !self.lagging && !self.full() {
            self.send(Out::Control(reply), NOTICE);
        }
    }
    pub(crate) fn lagging(&self) -> bool {
        self.lagging
    }
    pub(crate) fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }
}
impl Receiver {
    /// The next thing to send; `None` once the session has let the client go.
    pub(crate) async fn recv(&mut self) -> Option<Out> {
        loop {
            let item = self.rx.recv().await?;
            self.shared.queued.fetch_sub(item.size, Relaxed);
            let stale =
                matches!(item.out, Out::Data(_)) && item.lags != self.shared.lags.load(Relaxed);
            if !stale {
                return Some(item.out);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(out: Option<Out>) -> Vec<u8> {
        match out {
            Some(Out::Data(bytes)) => bytes.to_vec(),
            _ => panic!("expected terminal data"),
        }
    }

    #[tokio::test]
    async fn a_client_that_falls_behind_skips_to_the_next_screen() {
        let (mut tx, mut rx) = channel();
        let chunk: Arc<[u8]> = vec![b'x'; LIMIT / 4].into();
        assert!(tx.screen(b"first".as_slice().into()));
        for _ in 0..4 {
            assert!(tx.output(&chunk));
        }
        assert!(!tx.lagging());
        // The queue is full: this output and what follows is dropped.
        assert!(tx.output(&chunk));
        assert!(tx.lagging());
        assert!(tx.output(&chunk));
        tx.notice(Reply::Ok);
        assert!(tx.control(Reply::End));
        // Everything queued before the lag is skipped, replies excepted.
        assert!(matches!(rx.recv().await, Some(Out::Lagged)));
        assert!(matches!(rx.recv().await, Some(Out::Control(Reply::End))));
        assert!(tx.screen(b"second".as_slice().into()));
        assert!(!tx.lagging());
        assert!(tx.output(&Arc::from(b"more".as_slice())));
        assert_eq!(data(rx.recv().await), b"second");
        assert_eq!(data(rx.recv().await), b"more");
        drop(tx);
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn a_client_that_keeps_up_receives_everything_in_order() {
        let (mut tx, mut rx) = channel();
        let chunk: Arc<[u8]> = vec![b'x'; LIMIT / 2].into();
        for _ in 0..8 {
            assert!(tx.output(&chunk));
            tx.notice(Reply::Ok);
            assert_eq!(data(rx.recv().await).len(), chunk.len());
            assert!(matches!(rx.recv().await, Some(Out::Control(Reply::Ok))));
        }
        assert!(!tx.lagging());
        // A client can be made to take the screen whatever is queued.
        assert!(tx.output(&chunk));
        assert!(tx.resync() && tx.resync());
        assert!(matches!(rx.recv().await, Some(Out::Lagged)));
        assert!(tx.screen(b"screen".as_slice().into()));
        assert_eq!(data(rx.recv().await), b"screen");
        drop(rx);
        assert!(!tx.output(&chunk));
        assert!(tx.is_closed());
    }
}
