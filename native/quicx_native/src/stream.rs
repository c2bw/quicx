use super::*;
use crate::stops::Watch;
use std::cell::RefCell;
use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, Ordering};

thread_local! {
    // Shared only during a single poll. No buffer is held while a read waits.
    static SCRATCH: RefCell<Vec<u8>> = RefCell::new(vec![0; 65536]);
}
use quinn::{ReadError, RecvStream, SendStream, StoppedError, StreamId, WriteError};
use tokio::sync::Mutex as AsyncMutex;

/// The most a blocked write holds besides the caller's own binary. It is per
/// stream, so a peer that stops reading takes nothing from other connections.
const MAX_COPY: usize = 65536;

pub struct Stream {
    pub id: StreamId,
    tx: Option<AsyncMutex<SendStream>>,
    rx: Option<AsyncMutex<RecvStream>>,
    abort_tx: Token,
    abort_rx: Token,
    finished: AtomicBool,
    deliveries: TaskTracker,
}
impl Drop for Stream {
    fn drop(&mut self) {
        // Quinn finishes a dropped stream, which would make truncated data look
        // complete. After a real finish, a reset would discard unsent data.
        if !*self.finished.get_mut()
            && let Some(tx) = &mut self.tx
        {
            let _ = tx.get_mut().reset(0u32.into());
        }
    }
}
impl Stream {
    fn finish(&self, tx: &mut SendStream) -> Result<(), Atom> {
        tx.finish().map_err(|_| closed())?;
        self.finished.store(true, Ordering::Release);
        self.deliveries.spawn(tx.stopped());
        Ok(())
    }
    /// Waits until the peer has acknowledged a finished stream.
    pub async fn delivered(&self) -> Outcome {
        let tx = self.tx.as_ref().ok_or_else(wrong_direction)?;
        let outcome = tx.lock().await.stopped();
        match outcome.await {
            Ok(None) if self.finished.load(Ordering::Acquire) => Ok(Value::Ok),
            // Acknowledged, but only because it was reset.
            Ok(None) => Err(closed().into()),
            Ok(Some(code)) => Err(Failure::Code(stopped(), code.into_inner())),
            Err(StoppedError::ZeroRttRejected) => Err(zero_rtt_rejected().into()),
            Err(StoppedError::ConnectionLost(e)) => Err(e.into()),
        }
    }
    /// Waits until the peer stops this stream, whether or not it was finished.
    /// Returns `None` if that can no longer happen.
    pub async fn stopped(&self, watch: &mut Watch) -> Option<u64> {
        let known = async {
            let stopped = self.tx.as_ref()?.lock().await.stopped();
            match stopped.await {
                Ok(Some(code)) => Some(code.into_inner()),
                // Quinn reports nothing more after delivery.
                Ok(None) => std::future::pending().await,
                Err(_) => None,
            }
        };
        tokio::select! {
            biased;
            code = watch.code() => code,
            code = known => code
        }
    }
    pub fn writable(&self) -> bool {
        self.tx.is_some()
    }
    pub fn readable(&self) -> bool {
        self.rx.is_some()
    }
    pub fn abort(&self) {
        self.abort_tx.cancel();
        self.abort_rx.cancel();
    }
    pub async fn discard(&self) {
        if let Some(tx) = &self.tx {
            let mut tx = tx.lock().await;
            // Quinn goes on delivering a finished stream by itself.
            if !self.finished.load(Ordering::Acquire) {
                let _ = tx.reset(0u32.into());
            }
        }
        if let Some(rx) = &self.rx {
            let _ = rx.lock().await.stop(0u32.into());
        }
    }
    pub async fn read(&self, max: usize) -> Outcome {
        let mut rx = self.rx.as_ref().ok_or_else(wrong_direction)?.lock().await;
        let read = poll_fn(|cx| {
            SCRATCH.with(|scratch| {
                let mut scratch = scratch.borrow_mut();
                let limit = max.min(scratch.len());
                rx.poll_read(cx, &mut scratch[..limit]).map(|result| {
                    result.map(|n| {
                        if n == 0 {
                            Value::Eof
                        } else {
                            Value::Bytes(bytes::Bytes::copy_from_slice(&scratch[..n]))
                        }
                    })
                })
            })
        });
        let result = tokio::select! {
            biased;
            _ = self.abort_rx.cancelled() => return Err(closed().into()),
            r = read => r
        };
        match result {
            Ok(value) => Ok(value),
            Err(ReadError::Reset(code)) => Err(Failure::Code(reset(), code.into_inner())),
            Err(ReadError::ZeroRttRejected) => Err(zero_rtt_rejected().into()),
            Err(ReadError::ConnectionLost(e)) => Err(e.into()),
            Err(_) => Err(closed().into()),
        }
    }
    pub async fn operate(
        &self,
        op: Op,
        arg: i64,
        data: &mut Payload,
        progress: &mut usize,
    ) -> Outcome {
        let code = VarInt::from_u64(arg as u64).unwrap_or_default();
        if op == Op::StopSending {
            let rx = self.rx.as_ref().ok_or_else(wrong_direction)?;
            self.abort_rx.cancel();
            rx.lock().await.stop(code).map_err(|_| closed())?;
            return Ok(Value::Ok);
        }
        let tx = self.tx.as_ref().ok_or_else(wrong_direction)?;
        if op == Op::Reset {
            self.abort_tx.cancel();
            tx.lock().await.reset(code).map_err(|_| closed())?;
            self.finished.store(false, Ordering::Release);
            return Ok(Value::Ok);
        }
        let mut tx = tx.lock().await;
        match op {
            Op::Finish => self.finish(&mut tx)?,
            Op::Priority => tx.set_priority(arg as i32).map_err(|_| closed())?,
            Op::Write => {
                while *progress < data.len() {
                    let copy = data.with(|bytes| {
                        let end = bytes.len().min(*progress + MAX_COPY);
                        bytes::Bytes::copy_from_slice(&bytes[*progress..end])
                    });
                    let mut chunks = [copy];
                    while !chunks[0].is_empty() {
                        let result = tokio::select! {
                            biased;
                            _ = self.abort_tx.cancelled() => return Err(closed().into()),
                            r = tx.write_chunks(&mut chunks) => r
                        };
                        match result {
                            Ok(written) => *progress += written.bytes,
                            Err(WriteError::Stopped(code)) => {
                                return Err(Failure::Code(stopped(), code.into_inner()));
                            }
                            Err(WriteError::ZeroRttRejected) => {
                                return Err(zero_rtt_rejected().into());
                            }
                            Err(WriteError::ConnectionLost(e)) => return Err(e.into()),
                            Err(_) => return Err(closed().into()),
                        }
                    }
                }
                if arg != 0 {
                    self.finish(&mut tx)?;
                }
            }
            _ => return Err(invalid_handle().into()),
        }
        Ok(Value::Ok)
    }
}
type Halves = (Option<SendStream>, Option<RecvStream>);

fn both((tx, rx): (SendStream, RecvStream)) -> Halves {
    (Some(tx), Some(rx))
}
/// Streams that arrived before the connection closed can still be taken, so an
/// error for one direction must not hide a stream in the other.
async fn accept(c: &Connection) -> Result<Halves, quinn::ConnectionError> {
    Ok(tokio::select! {
        uni = c.accept_uni() => match uni {
            Ok(rx) => (None, Some(rx)),
            Err(_) => both(c.accept_bi().await?),
        },
        bidi = c.accept_bi() => match bidi {
            Ok(halves) => both(halves),
            Err(_) => (None, Some(c.accept_uni().await?)),
        },
    })
}
pub async fn open(h: &Handle, op: Op, pid: LocalPid) -> Outcome {
    let c = h.conn()?;
    let (tx, rx) = match op {
        Op::OpenUni => (Some(c.open_uni().await?), None),
        Op::OpenBidi => both(c.open_bi().await?),
        // Streams that have already arrived come first.
        _ => tokio::select! {
            biased;
            halves = accept(c) => halves?,
            _ = h.draining.cancelled() => return Err(closed().into()),
        },
    };
    let id = tx
        .as_ref()
        .map(SendStream::id)
        .or_else(|| rx.as_ref().map(RecvStream::id))
        .ok_or_else(internal)?;
    let s = Stream {
        id,
        tx: tx.map(AsyncMutex::new),
        rx: rx.map(AsyncMutex::new),
        abort_tx: Token::new(),
        abort_rx: Token::new(),
        finished: AtomicBool::new(false),
        deliveries: h.deliveries.clone(),
    };
    State::create(
        Some(h.clone()),
        Kind::Channel(Arc::new(s)),
        h.addr,
        h.cfg.clone(),
        &h.stop,
        pid,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn abort_is_idempotent_and_cancels_both_halves() {
        let s = Stream {
            id: StreamId::new(quinn::Side::Server, quinn::Dir::Bi, 0),
            tx: None,
            rx: None,
            abort_tx: Token::new(),
            abort_rx: Token::new(),
            finished: AtomicBool::new(false),
            deliveries: TaskTracker::new(),
        };
        s.abort();
        s.abort();
        assert!(s.abort_rx.is_cancelled() && s.abort_tx.is_cancelled());
    }
}
