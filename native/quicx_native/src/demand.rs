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

/// Arms or cancels the one notification this handle can have.
fn arm(h: &Handle, root: &Token, enable: bool) -> Option<Token> {
    let mut armed = h.notify.lock().unwrap();
    if !enable {
        if let Some(token) = armed.take() {
            token.cancel();
        }
        return None;
    }
    if armed.is_some() {
        return None;
    }
    let token = root.child_token();
    *armed = Some(token.clone());
    Some(token)
}

enum Notice {
    Closed(CloseInfo),
    Stopped(u64),
}

/// Sends an armed notification, or just disarms it if there is no event.
fn fire(h: &Handle, pid: LocalPid, token: &Token, notice: Option<Notice>) {
    // Held while sending, so that nothing arrives after it was cancelled.
    let _delivery = h.delivery.lock().unwrap();
    if token.is_cancelled() {
        return;
    }
    h.notify.lock().unwrap().take();
    if let Some(notice) = notice {
        let _ = OwnedEnv::new().send_and_clear(&pid, |e| {
            let event = match &notice {
                Notice::Closed(info) => (closed(), close_info(e, info)).encode(e),
                Notice::Stopped(code) => (stopped(), *code).encode(e),
            };
            (quicx(), handle_term(e, h), event).encode(e)
        });
    }
}

pub fn set_close_notify(h: &Handle, pid: LocalPid, root: &Token, enable: bool) -> Outcome {
    let _delivery = h.delivery.lock().unwrap();
    let owner = h.owner.lock().unwrap();
    if owner.is_none_or(|(p, _)| p != pid) {
        return Err(not_owner().into());
    }
    let conn = h.conn()?.clone();
    let Some(token) = arm(h, root, enable) else {
        return Ok(Value::Ok);
    };
    let handle = h.clone();
    tokio::spawn(async move {
        let err = tokio::select! {
            biased;
            _ = token.cancelled() => return,
            err = conn.closed() => err
        };
        fire(&handle, pid, &token, Some(Notice::Closed(err.into())));
    });
    Ok(Value::Ok)
}

pub fn set_stop_notify(h: &Handle, pid: LocalPid, enable: bool) -> Outcome {
    let _delivery = h.delivery.lock().unwrap();
    let owner = h.owner.lock().unwrap();
    if owner.is_none_or(|(p, _)| p != pid) {
        return Err(not_owner().into());
    }
    let (Kind::Channel(s), Some(parent)) = (h.kind.as_ref(), h.parent()) else {
        return Err(invalid_handle().into());
    };
    if !s.writable() {
        return Err(wrong_direction().into());
    }
    let conn = parent.conn()?.clone();
    let stops = session::stops(&conn).ok_or_else(internal)?;
    let Some(token) = arm(h, &h.stop, enable) else {
        return Ok(Value::Ok);
    };
    // From here on no packet is missed. Earlier ones are known to Quinn.
    let mut watch = stops.watch(s.id.into());
    let (handle, s) = (h.clone(), s.clone());
    tokio::spawn(async move {
        let code = tokio::select! {
            biased;
            _ = token.cancelled() => return,
            code = s.stopped(&mut watch) => code,
            _ = conn.closed() => None
        };
        drop(watch);
        fire(&handle, pid, &token, code.map(Notice::Stopped));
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
