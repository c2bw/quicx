use super::*;
use tokio::sync::OwnedSemaphorePermit;

pub async fn set(h: &Handle, pid: LocalPid, credit: i64) -> Outcome {
    let stop = {
        let _delivery = h.delivery.lock().unwrap();
        let owner = h.owner.lock().unwrap();
        if owner.is_none_or(|(p, _)| p != pid) {
            return Err(not_owner().into());
        }
        let mut active = h.active.lock().unwrap();
        if credit == 0 {
            active.take()
        } else {
            match h.kind.as_ref() {
                Kind::Channel(s) if !s.readable() => return Err(wrong_direction().into()),
                Kind::Session(..) if !h.cfg.datagrams => return Err(disabled().into()),
                Kind::Listener(..) | Kind::Client(_) => return Err(invalid_handle().into()),
                _ => (),
            }
            let permit = h.reader.clone().try_acquire_owned().map_err(|_| busy())?;
            let token = h.stop.child_token();
            *active = Some(token.clone());
            let handle = h.clone();
            tokio::spawn(async move { pump(handle, pid, credit, token, permit).await });
            return Ok(Value::Ok);
        }
    };
    if let Some(token) = stop {
        token.cancel();
        drop(h.reader.acquire().await.map_err(|_| closed())?);
        flush_last(h);
    }
    Ok(Value::Ok)
}

/// The pumps release their permit just before their last message, but hold the
/// delivery lock until it is sent. Taking the lock once means nothing arrives late.
fn flush_last(h: &Handle) {
    drop(h.delivery.lock().unwrap());
}

pub async fn set_streams(h: &Handle, pid: LocalPid, credit: i64) -> Outcome {
    let stop = {
        let _delivery = h.delivery.lock().unwrap();
        let owner = h.owner.lock().unwrap();
        if owner.is_none_or(|(p, _)| p != pid) {
            return Err(not_owner().into());
        }
        if !matches!(h.kind.as_ref(), Kind::Session(..)) {
            return Err(invalid_handle().into());
        }
        let mut active = h.active_streams.lock().unwrap();
        if credit == 0 {
            active.take()
        } else {
            let permit = h
                .stream_reader
                .clone()
                .try_acquire_owned()
                .map_err(|_| busy())?;
            let token = h.stop.child_token();
            *active = Some(token.clone());
            let handle = h.clone();
            tokio::spawn(async move { pump_streams(handle, pid, credit, token, permit).await });
            return Ok(Value::Ok);
        }
    };
    if let Some(token) = stop {
        token.cancel();
        drop(h.stream_reader.acquire().await.map_err(|_| closed())?);
        flush_last(h);
    }
    Ok(Value::Ok)
}

pub fn set_close_notify(h: &Handle, pid: LocalPid, root: &Token, enable: bool) -> Outcome {
    let _delivery = h.delivery.lock().unwrap();
    let owner = h.owner.lock().unwrap();
    if owner.is_none_or(|(p, _)| p != pid) {
        return Err(not_owner().into());
    }
    let conn = h.conn()?.clone();
    let mut guard = h.close_notify.lock().unwrap();
    if !enable {
        if let Some(token) = guard.take() {
            token.cancel();
        }
        return Ok(Value::Ok);
    }
    if guard.is_some() {
        return Ok(Value::Ok);
    }
    let token = root.child_token();
    *guard = Some(token.clone());
    let handle = h.clone();
    tokio::spawn(async move {
        let err = tokio::select! {
            biased;
            _ = token.cancelled() => return,
            err = conn.closed() => err
        };
        let info: CloseInfo = err.into();
        let should_send = {
            let _delivery = handle.delivery.lock().unwrap();
            let mut active = handle.close_notify.lock().unwrap();
            if active.is_some() && !token.is_cancelled() {
                active.take();
                true
            } else {
                false
            }
        };
        if should_send {
            let mut env = OwnedEnv::new();
            let _ = env.send_and_clear(&pid, |e| {
                (
                    quicx(),
                    handle_term(e, &handle),
                    (closed(), close_info(e, &info)),
                )
                    .encode(e)
            });
        }
    });
    Ok(Value::Ok)
}

async fn pump(
    h: Handle,
    pid: LocalPid,
    mut credit: i64,
    token: Token,
    permit: OwnedSemaphorePermit,
) {
    let mut env = OwnedEnv::new();
    loop {
        let read = async {
            match h.kind.as_ref() {
                Kind::Channel(s) => s.read(h.cfg.chunk_size).await,
                _ => datagram::read(&h).await,
            }
        };
        let result = tokio::select! {
            biased;
            _ = token.cancelled() => return,
            result = read => result
        };
        let terminal = !matches!(result, Ok(Value::Bytes(_)));
        credit -= 1;
        // Release before sending the last notification so its recipient can rearm.
        if terminal || credit == 0 {
            let _delivery = h.delivery.lock().unwrap();
            h.active.lock().unwrap().take();
            drop(permit);

            notify(&mut env, &pid, &h, &result);
            if !terminal {
                let _ = env
                    .send_and_clear(&pid, |e| (quicx(), handle_term(e, &h), passive()).encode(e));
            }
            return;
        }
        if !notify(&mut env, &pid, &h, &result) {
            return;
        }
    }
}

async fn pump_streams(
    h: Handle,
    pid: LocalPid,
    mut credit: i64,
    token: Token,
    permit: OwnedSemaphorePermit,
) {
    let mut env = OwnedEnv::new();
    loop {
        let result = tokio::select! {
            biased;
            _ = token.cancelled() => return,
            result = stream::open(&h, Op::AcceptStream, pid) => result
        };
        let terminal = !matches!(result, Ok(Value::Handle(_)));
        credit -= 1;
        if terminal || credit == 0 {
            let _delivery = h.delivery.lock().unwrap();
            h.active_streams.lock().unwrap().take();
            drop(permit);

            notify_stream(&mut env, &pid, &h, &result);
            if !terminal {
                let _ = env.send_and_clear(&pid, |e| {
                    (quicx(), handle_term(e, &h), streams_passive()).encode(e)
                });
            }
            return;
        }
        if !notify_stream(&mut env, &pid, &h, &result) {
            return;
        }
    }
}

fn notify(env: &mut OwnedEnv, pid: &LocalPid, h: &Handle, result: &Outcome) -> bool {
    env.send_and_clear(pid, |e| {
        let event = match result {
            Ok(Value::Bytes(b)) => (
                if matches!(h.kind.as_ref(), Kind::Channel(_)) {
                    chunk()
                } else {
                    packet()
                },
                binary(e, b),
            )
                .encode(e),
            Ok(Value::Eof) => finished().encode(e),
            Err(Failure::Code(a, n)) if *a == reset() => (*a, *n).encode(e),
            _ => encode(e, result),
        };
        (quicx(), handle_term(e, h), event).encode(e)
    })
    .is_ok()
}

fn notify_stream(env: &mut OwnedEnv, pid: &LocalPid, h: &Handle, result: &Outcome) -> bool {
    env.send_and_clear(pid, |e| {
        let event = match result {
            Ok(Value::Handle(s)) => (stream_atom(), handle_term(e, s)).encode(e),
            _ => encode(e, result),
        };
        (quicx(), handle_term(e, h), event).encode(e)
    })
    .is_ok()
}
