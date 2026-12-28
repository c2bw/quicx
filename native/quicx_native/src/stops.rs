//! Reports STOP_SENDING, also for streams that Quinn has finished with.
//!
//! quinn-proto 0.11 forgets a send stream once the peer has acknowledged all of
//! it, and ignores a later STOP_SENDING. Some protocols give that frame a
//! meaning at any time, so the packet keys look for it in received packets.
use crate::frames;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

/// The streams of one connection that wait for a STOP_SENDING.
#[derive(Default)]
pub struct Stops {
    /// Lets connections that don't use this skip reading their packets.
    any: AtomicBool,
    streams: Mutex<HashMap<u64, oneshot::Sender<u64>>>,
}

impl Stops {
    pub fn watch(self: Arc<Self>, stream: u64) -> Watch {
        let (tx, rx) = oneshot::channel();
        let mut streams = self.streams.lock().unwrap();
        streams.insert(stream, tx);
        self.any.store(true, Ordering::Release);
        drop(streams);
        Watch {
            stops: self,
            stream,
            rx,
        }
    }

    /// Quinn holds its connection lock during this call.
    pub fn received(&self, frames: &[u8]) {
        if !self.any.load(Ordering::Acquire) {
            return;
        }
        frames::stop_sending(frames, |stream, code| {
            let waiting = self.streams.lock().unwrap().remove(&stream);
            if let Some(tx) = waiting {
                let _ = tx.send(code);
            }
        });
    }
}

pub struct Watch {
    stops: Arc<Stops>,
    stream: u64,
    rx: oneshot::Receiver<u64>,
}

impl Watch {
    pub async fn code(&mut self) -> Option<u64> {
        (&mut self.rx).await.ok()
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.rx.close();
        let mut streams = self.stops.streams.lock().unwrap();
        // A newer watch may have taken the place of this one.
        if streams.get(&self.stream).is_some_and(|tx| tx.is_closed()) {
            streams.remove(&self.stream);
        }
        self.stops.any.store(!streams.is_empty(), Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leaves_nothing_behind() {
        let stops = Arc::<Stops>::default();
        let mut first = stops.clone().watch(4);
        let second = stops.clone().watch(8);
        stops.received(&[0x05, 4, 9]);
        stops.received(&[0x05, 4, 10]);
        assert_eq!(first.rx.try_recv(), Ok(9));
        drop(first);
        assert!(stops.any.load(Ordering::Acquire));

        let mut newer = stops.clone().watch(8);
        drop(second);
        stops.received(&[0x05, 8, 11]);
        assert_eq!(newer.rx.try_recv(), Ok(11));
        drop(newer);
        assert!(!stops.any.load(Ordering::Acquire));
        assert!(stops.streams.lock().unwrap().is_empty());
    }
}
