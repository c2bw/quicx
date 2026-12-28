//! Reads the frames of decrypted packets, as far as this library needs them.

fn varint(bytes: &mut &[u8]) -> Option<u64> {
    let len = 1 << (bytes.first()? >> 6);
    let value = take(bytes, len)?;
    let first = u64::from(value[0] & 0x3f);
    Some(value[1..].iter().fold(first, |n, b| n << 8 | u64::from(*b)))
}

fn take<'a>(bytes: &mut &'a [u8], len: u64) -> Option<&'a [u8]> {
    let (taken, rest) = bytes.split_at_checked(usize::try_from(len).ok()?)?;
    *bytes = rest;
    Some(taken)
}

fn skip_varints(bytes: &mut &[u8], count: u64) -> Option<()> {
    for _ in 0..count {
        varint(bytes)?;
    }
    Some(())
}

/// Skips a length and that many bytes.
fn skip_data(bytes: &mut &[u8]) -> Option<()> {
    let len = varint(bytes)?;
    take(bytes, len).map(drop)
}

/// Skips the rest of an ACK, after its type.
fn skip_ack(bytes: &mut &[u8], ecn: bool) -> Option<()> {
    // Largest acknowledged and delay, then the ranges after the first one.
    skip_varints(bytes, 2)?;
    let ranges = varint(bytes)?;
    skip_varints(bytes, 1)?;
    for _ in 0..ranges {
        skip_varints(bytes, 2)?;
    }
    skip_varints(bytes, if ecn { 3 } else { 0 })
}

/// Whether these frames are one ACK followed by padding.
pub fn only_ack(frames: &[u8]) -> bool {
    let mut rest = frames;
    let kind = varint(&mut rest);
    matches!(kind, Some(0x02 | 0x03))
        && skip_ack(&mut rest, kind == Some(0x03)).is_some()
        && rest.iter().all(|byte| *byte == 0)
}

/// Calls `found` with the stream and code of each STOP_SENDING. Returns `None`
/// at a frame that is malformed or unknown, for which Quinn closes the connection.
pub fn stop_sending(frames: &[u8], mut found: impl FnMut(u64, u64)) -> Option<()> {
    let mut rest = frames;
    while !rest.is_empty() {
        let bytes = &mut rest;
        let kind = varint(bytes)?;
        match kind {
            // PADDING, PING, HANDSHAKE_DONE, IMMEDIATE_ACK
            0x00 | 0x01 | 0x1e | 0x1f => (),
            0x02 | 0x03 => skip_ack(bytes, kind == 0x03)?,
            // RESET_STREAM
            0x04 => skip_varints(bytes, 3)?,
            0x05 => found(varint(bytes)?, varint(bytes)?),
            // CRYPTO
            0x06 => {
                skip_varints(bytes, 1)?;
                skip_data(bytes)?;
            }
            // NEW_TOKEN
            0x07 => skip_data(bytes)?,
            // STREAM, with an optional offset and length
            0x08..=0x0f => {
                skip_varints(bytes, if kind & 0x04 == 0 { 1 } else { 2 })?;
                if kind & 0x02 == 0 {
                    return Some(());
                }
                skip_data(bytes)?;
            }
            // MAX_STREAM_DATA, STREAM_DATA_BLOCKED
            0x11 | 0x15 => skip_varints(bytes, 2)?,
            // Other limits, RETIRE_CONNECTION_ID
            0x10..=0x17 | 0x19 => skip_varints(bytes, 1)?,
            // NEW_CONNECTION_ID, which ends in a 16-byte token
            0x18 => {
                skip_varints(bytes, 2)?;
                let len = take(bytes, 1)?[0];
                take(bytes, u64::from(len) + 16)?;
            }
            // PATH_CHALLENGE, PATH_RESPONSE
            0x1a | 0x1b => drop(take(bytes, 8)?),
            // CONNECTION_CLOSE, by the transport or the application
            0x1c | 0x1d => {
                skip_varints(bytes, if kind == 0x1c { 2 } else { 1 })?;
                skip_data(bytes)?;
            }
            // DATAGRAM, without or with a length
            0x30 => return Some(()),
            0x31 => skip_data(bytes)?,
            // ACK_FREQUENCY
            0xaf => skip_varints(bytes, 4)?,
            _ => return None,
        }
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognizes_packets_with_only_an_ack() {
        // Largest 5, delay 1, no more ranges, first range 5.
        let ack = [0x02, 5, 1, 0, 5];
        assert!(only_ack(&ack));
        assert!(only_ack(&[&ack[..], &[0; 100]].concat()));
        // A two-byte number, one more range, and ECN counts.
        assert!(only_ack(&[0x03, 0x41, 0x00, 1, 1, 5, 2, 3, 9, 0, 1, 0, 0]));

        // Followed by a PING, or by stream data.
        assert!(!only_ack(&[&ack[..], &[0x01, 0, 0]].concat()));
        assert!(!only_ack(&[&ack[..], &[0x0b, 0, 1, b'x']].concat()));
        // No ACK, or cut short.
        assert!(!only_ack(&[]));
        assert!(!only_ack(&[0; 20]));
        assert!(!only_ack(&[0x01, 0, 0]));
        assert!(!only_ack(&[0x02, 5, 1, 9, 5, 1]));
    }

    #[test]
    fn finds_stops_between_all_other_frames() {
        const STOP: [u8; 4] = [0x05, 4, 0x41, 0x00];
        fn stops(frames: &[u8]) -> (Vec<(u64, u64)>, bool) {
            let mut all = vec![];
            let complete = stop_sending(frames, |id, code| all.push((id, code)));
            (all, complete.is_some())
        }
        // Contents of 5 look like another stop if a length is misread.
        let mut new_id = vec![0x18, 1, 0, 8];
        new_id.extend([5; 24]);
        let frames: &[&[u8]] = &[
            &[0, 0, 0],
            &[0x01],
            &[0x02, 5, 5, 1, 5, 5, 5],
            &[0x03, 5, 5, 0, 5, 5, 5, 5],
            &[0x04, 5, 5, 5],
            &[0x06, 5, 3, 5, 5, 5],
            &[0x07, 2, 5, 5],
            &[0x0a, 5, 2, 5, 5],
            &[0x0b, 5, 0],
            &[0x0e, 5, 5, 2, 5, 5],
            &[0x0f, 5, 0x45, 5, 0x40, 2, 5, 5],
            &[0x10, 5],
            &[0x11, 5, 5],
            &[0x12, 5],
            &[0x13, 5],
            &[0x14, 5],
            &[0x15, 5, 5],
            &[0x16, 5],
            &[0x17, 5],
            &new_id,
            &[0x19, 5],
            &[0x1a, 5, 5, 5, 5, 5, 5, 5, 5],
            &[0x1b, 5, 5, 5, 5, 5, 5, 5, 5],
            &[0x1c, 5, 5, 2, 5, 5],
            &[0x1d, 5, 2, 5, 5],
            &[0x1e],
            &[0x1f],
            &[0x31, 2, 5, 5],
            &[0x40, 0xaf, 5, 5, 5, 5],
        ];
        for frame in frames {
            let packet = [frame, &STOP[..]].concat();
            assert_eq!(stops(&packet), (vec![(4, 256)], true), "{frame:x?}");
            // Cut short, a frame must not run into anything else.
            assert_eq!(stops(&frame[..frame.len() - 1]).0, vec![], "{frame:x?}");
        }
        let all = [&frames.concat()[..], &STOP, &STOP].concat();
        assert_eq!(stops(&all), (vec![(4, 256); 2], true));

        // These reach to the end of the packet.
        for kind in [0x08, 0x09, 0x0c, 0x0d, 0x30] {
            let packet = [&STOP[..], &[kind, 0, 0], &STOP].concat();
            assert_eq!(stops(&packet), (vec![(4, 256)], true));
        }
        assert_eq!(stops(&[0x21, 0x05, 1, 1]), (vec![], false));
        assert_eq!(stops(&[0x05, 4]), (vec![], false));
        assert_eq!(stops(&[]), (vec![], true));
    }
}
