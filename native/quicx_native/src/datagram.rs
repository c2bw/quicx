use super::*;
pub async fn read(h: &Handle) -> Outcome {
    if !h.cfg.datagrams {
        return Err(disabled().into());
    }
    Ok(Value::Bytes(h.conn()?.read_datagram().await?))
}
pub fn max_size(h: &Handle) -> Outcome {
    if !h.cfg.datagrams {
        return Err(disabled().into());
    }
    let c = h.conn()?;
    if let Some(err) = c.close_reason() {
        return Err(err.into());
    }
    let size = c.max_datagram_size().ok_or_else(unsupported)?;
    Ok(Value::Size(size))
}
pub async fn send(h: &Handle, payload: Vec<u8>) -> Outcome {
    if !h.cfg.datagrams {
        return Err(disabled().into());
    }
    let c = h.conn()?;
    if let Some(err) = c.close_reason() {
        return Err(err.into());
    }
    let size = c.max_datagram_size().ok_or_else(unsupported)?;
    if payload.len() > size {
        return Err(too_large().into());
    }
    if payload.len() > c.datagram_send_buffer_space() {
        h.full.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Err(queue_full().into());
    }
    // Poll once. Quinn's non-waiting send could evict earlier datagrams.
    let send = c.send_datagram_wait(payload.into());
    match send.now_or_never() {
        Some(Ok(())) => Ok(Value::Ok),
        Some(Err(quinn::SendDatagramError::ConnectionLost(err))) => Err(err.into()),
        Some(Err(quinn::SendDatagramError::TooLarge)) => Err(too_large().into()),
        Some(Err(quinn::SendDatagramError::Disabled)) => Err(disabled().into()),
        Some(Err(_)) => Err(unsupported().into()),
        None => {
            h.full.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Err(queue_full().into())
        }
    }
}
