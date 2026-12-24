use crate::{
    app, codec,
    endpoint::{link, link::fault, net},
    packet,
};
use dope_manifold::{io, post};

pub(in crate::endpoint) fn hear<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
    to: packet::Id,
    bytes: &mut [u8],
    mut away: Option<net::Place<A::Path>>,
) -> Result<link::Verdict, fault::Fault<A::Error>> {
    let core = &mut seat.core;
    let now = core.wire.pass.now;
    let size = bytes.len() as u32;
    let state = &mut core.own.net;
    let next = state.packets.seen.next();
    let keys = &mut core.open.keys;
    let Some(opened) = keys.open(bytes, next, now.ns())? else {
        let token = bytes.last_chunk();
        if token.is_some_and(|token| state.ids.peer.is_reset(token)) {
            return Err(app::Closed::Reset.into());
        }
        return Ok(link::Verdict::Junk);
    };
    if opened.is_first {
        const MOST: u64 = 3_000_000_000;
        keys.end(now.ns() + state.road.pace.trip.rest().min(MOST));
    }
    if !state.packets.seen.is_new(opened.number) {
        return Ok(link::Verdict::Junk);
    }
    let frames = &mut bytes[opened.frames];
    if let Some(place) = away
        && opened.number >= next
        && is_moving(frames)
    {
        state.follow(place, to, core.all, core.wire)?;
    }
    state.ids.used = to;
    state.packets.spoke = None;
    state.heard = now;
    if next == 0
        && let Some(name) = core.own.entry.first.take()
    {
        core.all.names.retire(name);
    }
    if let (link::Took::Whole, asks) = walk(seat, frames, &mut away)? {
        let seen = &mut seat.core.own.net.packets.seen;
        seen.note(opened.number, asks, now);
    }
    use std::mem::take;
    let own = &mut *seat.core.own;
    let took = take(&mut own.net.road.pace.took);
    own.purse.moved(0, size.saturating_add(took), now);
    Ok(link::Verdict::Heard)
}

#[cold]
fn is_moving(frames: &[u8]) -> bool {
    let mut input = codec::Reader::new(frames);
    while !input.is_empty() {
        match codec::Frame::read(&mut input) {
            Ok(frame) if frame.is_probing() => {}
            Ok(_) => return true,
            Err(_) => break,
        }
    }
    false
}

fn walk<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
    mut frames: &mut [u8],
    away: &mut Option<net::Place<A::Path>>,
) -> Result<(link::Took, bool), fault::Fault<A::Error>> {
    let mut asks = false;
    while let Some(&kind) = frames.first() {
        let short = |_short| fault::Fault::Wire(codec::Code::Frame, kind);
        let took;
        (took, frames) = match kind {
            0 => {
                let mut input = codec::Reader::new(frames);
                input.zeros();
                let left = input.left();
                frames = pass(frames, left);
                continue;
            }
            2 => {
                let mut input = codec::Reader::new(&frames[1..]);
                let read = codec::Ack::read(&mut input, false);
                let Ok(ack) = &read else {
                    use crate::codec::Short;
                    return Err(short(Short));
                };
                let left = input.left();
                acked(&mut seat.core, ack)?;
                frames = pass(frames, left);
                continue;
            }
            9 | 11 => {
                use crate::endpoint::link::turn::wholes;
                wholes(seat, frames)?
            }
            8..=15 => {
                use crate::{codec::Part, endpoint::link::frames::take};
                let (part, rest) = Part::read(frames).map_err(short)?;
                (take(seat, part)?, rest)
            }
            0x30 | 0x31 => {
                use crate::{app::Limits, codec::datagram};
                let count = frames.len();
                let (bytes, rest) = datagram(frames).map_err(short)?;
                let link::Core {
                    open,
                    own,
                    host,
                    wire,
                    ..
                } = &mut seat.core;
                let most = Limits::of::<A>(own.hold.side).datagram;
                if count - rest.len() > usize::from(most) {
                    return Err(codec::Code::Protocol.into());
                }
                let told = open.app.datagram(host, wire.pass.now, bytes);
                told.map_err(fault::Fault::App)?;
                (link::Took::Whole, rest)
            }
            _ => {
                let Some((left, asking)) = other(seat, frames, away)? else {
                    return Ok((link::Took::Short, asks));
                };
                frames = pass(frames, left);
                asks |= asking;
                continue;
            }
        };
        asks = true;
        if let link::Took::Short = took {
            return Ok((took, asks));
        }
    }
    Ok((link::Took::Whole, asks))
}

fn pass(frames: &mut [u8], left: usize) -> &mut [u8] {
    let at = frames.len() - left;
    &mut frames[at..]
}

fn acked<'d, A: app::App<'d>, I: post::Post<'d>>(
    core: &mut link::Core<'_, 'd, A, I>,
    ack: &codec::Ack<'_>,
) -> Result<(), codec::Code> {
    let state = &mut core.own.net;
    state.packets.acked(ack, &mut state.road, core.wire)?;
    state.draft.probes = 0;
    core.open.keys.acked(ack.top());
    Ok(())
}

#[cold]
fn other<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
    frames: &mut [u8],
    away: &mut Option<net::Place<A::Path>>,
) -> Result<Option<(usize, bool)>, fault::Fault<A::Error>> {
    use crate::endpoint::link::frames::{over, raise};
    let (frames, rest) = frames.split_at_mut(frames.len());
    let came = io::Input::new(rest, 0);
    let mut input = codec::Reader::new(frames);
    let frame = codec::Frame::read(&mut input)?;
    let took = match frame {
        codec::Frame::Blocked(codec::Limit::Stream(id, _)) => {
            use crate::endpoint::link::frames::{Slot, slot};
            match slot(&mut seat.core, (seat.table, seat.streams), id, true)? {
                Slot::Short => link::Took::Short,
                _ => link::Took::Whole,
            }
        }
        codec::Frame::Reset { id, code, size } => over(seat, (id, code), Some(size))?,
        codec::Frame::Stop { id, code } => over(seat, (id, code), None)?,
        codec::Frame::Max(codec::Limit::Stream(id, limit)) => raise(seat, id, limit)?,
        codec::Frame::Max(codec::Limit::Streams(dir, limit)) => {
            seat.table.raise(dir, limit.get());
            link::Took::Whole
        }
        frame => {
            control(&mut seat.core, frame, &came, away)?;
            link::Took::Whole
        }
    };
    Ok(match took {
        link::Took::Whole => Some((input.left(), frame.is_asking())),
        link::Took::Short => None,
    })
}

#[cold]
fn late(bytes: &[u8]) -> crate::Error {
    use dope_tls::rustls::{AlertDescription, Error};
    let cause = Error::InappropriateHandshakeMessage {
        expect_types: Vec::new(),
        got_type: bytes.first().copied().unwrap_or_default().into(),
    };
    crate::Error::Tls(cause, AlertDescription::UnexpectedMessage.into())
}

fn control<'w, 'd, A: app::App<'d>, I: post::Post<'d>>(
    core: &mut link::Core<'_, 'd, A, I>,
    frame: codec::Frame<'w>,
    came: &io::Input<'w>,
    away: &mut Option<net::Place<A::Path>>,
) -> Result<(), fault::Fault<A::Error>> {
    let state = &mut core.own.net;
    let all = &mut *core.all;
    match frame {
        codec::Frame::Ack(ref ack) => acked(core, ack)?,
        codec::Frame::Max(codec::Limit::Data(limit)) => state.limits.credit.cap.raise(limit.get()),
        codec::Frame::Crypto { offset, bytes } => {
            let hand = state.crypto.hand.as_mut().ok_or_else(|| late(bytes))?;
            hand.crypto(offset, bytes, (came, &(&core.wire.pass).into()))?;
        }
        codec::Frame::Token(_) if state.crypto.hand.is_none() => {
            return Err(codec::Code::Protocol.into());
        }
        codec::Frame::Issue {
            index,
            prior,
            id,
            token,
        } => {
            let names = &mut all.names;
            let ids = &mut state.ids;
            let gone = ids.learn(state.row, names, (index, prior), (id, token))?;
            for index in gone.into_iter().flatten() {
                state.draft.owe(codec::Frame::Retire(index))?;
            }
        }
        codec::Frame::Retire(index) => {
            let ids = &mut state.ids;
            if let Some(id) = ids.own.retire(index, ids.used)? {
                all.names.retire(id.random());
            }
            ids.issue(state.row, &mut all.names, &mut state.draft)?;
        }
        codec::Frame::Ask(data) => {
            let mut home = state.road.place();
            let place = away.as_mut().unwrap_or(&mut home);
            state.road.answer(place, data);
        }
        codec::Frame::Answer(data) => {
            let moved = state.road.proven(data);
            state.moved(moved, &mut core.wire.out);
        }
        codec::Frame::Done => {
            state.crypto.confirm(&mut state.road.pace)?;
        }
        codec::Frame::Close {
            app: top,
            code,
            reason,
        } => {
            let how = app::Closed::Peer {
                app: top,
                code,
                reason: reason.to_vec(),
            };
            return Err(how.into());
        }
        _ => {}
    }
    Ok(())
}
