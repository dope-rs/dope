use crate::{
    app, codec, endpoint,
    endpoint::{link, link::fault, net},
};
use dope::timer;
use dope_manifold::post;

/// when to visit a connection again, and whether it lacks a page
pub(in crate::endpoint) struct Next {
    pub(in crate::endpoint) due: timer::Due,
    pub(in crate::endpoint) more: bool,
    pub(in crate::endpoint) dry: bool,
}

pub(in crate::endpoint) fn visit<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
) -> Result<Next, fault::Fault<A::Error>> {
    let now = seat.core.wire.pass.now;
    let state = &mut seat.core.own.net;
    state.draft.left = state.road.burst();
    let is_odd = seat.core.open.keys.is_past()
        | state.road.width.is_due(now)
        | state.crypto.hand.is_some()
        | state.road.is_odd()
        | state.draft.is_behind()
        | !state.packets.gone.is_empty();
    let (stop, more) = speak(seat, is_odd)?;
    let link::Core { own, open, .. } = &seat.core;
    let state = &own.net;
    let mut quiet = state.quiet::<A::Pace>();
    if quiet.is_past(now) {
        use crate::app::Limits;
        quiet = state.silence::<A::Pace>(Limits::of::<A>(own.hold.side).idle);
    }
    let mut due = seat.streams.due().min(quiet).min(own.due);
    let mut clock = state.due();
    if let Some(net::Block::Clock(at)) = stop {
        clock = net::first(clock, Some(at));
    }
    let is_shut = matches!(stop, Some(net::Block::Budget));
    if !is_shut {
        due = due.min(state.packets.seen.due());
    }
    if is_odd {
        clock = net::first(clock, net::first(open.keys.due(), state.road.due()));
        if !is_shut {
            clock = net::first(clock, state.crypto.due(&state.road.pace));
        }
    }
    if let Some(at) = clock {
        due = due.min(endpoint::until(at, now));
    }
    Ok(Next {
        due,
        more: more || matches!(stop, Some(net::Block::Enough)),
        dry: matches!(stop, Some(net::Block::Page)),
    })
}

fn caught(result: Result<(), net::Stop>) -> Result<Option<net::Block>, codec::Code> {
    Ok(net::Stop::block(result)?.err())
}

fn speak<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
    is_odd: bool,
) -> Result<(Option<net::Block>, bool), fault::Fault<A::Error>> {
    let mut stop = None;
    if is_odd {
        stop = first(seat)?;
    }
    let is_late = seat.core.own.late;
    let left = seat.core.own.net.draft.left;
    if !is_late && stop.is_none() && seat.core.own.stuck != 0 {
        stop = stuck(seat)?;
    }
    let block = call(seat)?;
    let is_shut = block.is_some();
    stop = stop.or(block);
    if is_late && stop.is_none() && seat.core.own.stuck != 0 {
        stop = stuck(seat)?;
    }
    let own = &mut seat.core.own;
    if own.net.draft.left != left {
        own.late = is_shut && !is_late;
    }
    let (block, more) = turns(seat)?;
    stop = stop.or(block);
    grant(seat)?;
    let mut out = seat.core.out();
    if stop.is_none() && (out.net.draft.is_behind() || out.net.packets.is_short()) {
        stop = caught(out.owed().and_then(|()| out.repeat()))?;
    }
    if !matches!(stop, Some(net::Block::Page)) {
        let block = caught(out.close())?;
        stop = stop.or(block);
    }
    if is_odd && stop.is_none() {
        stop = caught(out.widen())?;
    }
    Ok((stop, more))
}

#[cold]
fn first<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
) -> Result<Option<net::Block>, codec::Code> {
    let core = &mut seat.core;
    core.own.net.packets.rekey(&mut core.open.keys, core.wire);
    let mut stop = caught(core.own.net.shake(core.wire))?;
    if stop.is_none() {
        let mut out = core.out();
        if out.net.draft.open.is_none() {
            caught(out.widen())?;
        }
        stop = caught(out.notes().and_then(|()| out.owed()))?;
    }
    cuts(seat)?;
    Ok(stop)
}

fn cuts<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
) -> Result<(), codec::Code> {
    let oldest = seat.core.own.net.packets.oldest();
    let mut i = 0;
    while let Some(&id) = seat.core.own.net.packets.gone.get(i) {
        let own = &mut seat.core.own;
        let at = seat.table.find(id);
        let place = at.and_then(|at| seat.streams.at(at));
        let mut over = None;
        if let Some(place) = place {
            use crate::stream::End;
            let flow = place.own;
            if let End::Cut(number) = flow.go.end()
                && oldest <= number
            {
                i += 1;
                continue;
            }
            flow.go.pass(0, true);
            over = flow.is_over().then_some(place.at);
        }
        own.net.packets.gone.swap_remove(i);
        if let Some(at) = over {
            use crate::endpoint::link::turn::close;
            close(seat, at);
        }
    }
    Ok(())
}

fn stuck<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
) -> Result<Option<net::Block>, fault::Fault<A::Error>> {
    use o3::data::set::Bits;
    let mut left = seat.core.own.stuck;
    while let Some(at) = Bits(left).after(seat.core.own.next) {
        use crate::{endpoint::link::turn::again, packet::PIECE};
        if seat.core.wire.units.spend().is_err() {
            return Ok(Some(net::Block::Enough));
        }
        let ready = seat.core.out().ready(PIECE);
        if let Err(block) = net::Stop::block(ready)? {
            return Ok(Some(block));
        }
        seat.core.own.next = at;
        let before = sent(seat, at);
        let block = again(seat, at as usize)?;
        let is_over = before != sent(seat, at);
        let own = &mut seat.core.own;
        match block {
            Some(net::Block::Credit) => left &= !(1 << at),
            Some(block) => {
                own.next += u32::from(is_over);
                return Ok(Some(block));
            }
            None => left &= !(1 << at) | own.stuck,
        }
        own.next += 1;
    }
    Ok(None)
}

fn sent<'d, A: app::App<'d>, I, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
    at: u32,
) -> u64 {
    const TURN: u64 = 16_384;
    let place = seat.streams.at(at as usize);
    place.map_or(0, |place| place.own.go.sent() / TURN)
}

fn turns<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
) -> Result<(Option<net::Block>, bool), fault::Fault<A::Error>> {
    let mut stop = None;
    let mut more = false;
    let mut round = seat.streams.round(seat.core.wire.pass.now);
    while let Some(place) = seat.streams.next(&mut round) {
        use crate::endpoint::link::{
            piece::Source,
            turn::{done, turn},
        };
        let at = place.at;
        let own = &seat.core.own;
        if own.stuck & 1 << at != 0 && !place.live.is_late() {
            continue;
        }
        let Some(id) = seat.table.id(at) else {
            use crate::endpoint::link::gone::held;
            held(seat, at);
            continue;
        };
        let said = turn(&mut seat.core, seat.window, (place, id), Source::Kept)?;
        done(seat, at, &said);
        more |= said.is_spent;
        stop = said.block.filter(|block| block.is_shared()).or(stop);
    }
    Ok((stop, more))
}

fn grant<'d, A: app::App<'d>, I, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
) -> Result<(), codec::Code> {
    use crate::stream::Dir;
    let own = &mut *seat.core.own;
    for dir in [Dir::Bi, Dir::Uni] {
        if let Some(limit) = seat.table.grant(dir) {
            use crate::codec::{Frame, Limit, Varint};
            let limit = Limit::Streams(dir, Varint::most(limit));
            own.net.draft.owe(Frame::Max(limit))?;
            own.hold.bi = seat.table.peer(Dir::Bi);
        }
    }
    Ok(())
}

fn call<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
) -> Result<Option<net::Block>, fault::Fault<A::Error>> {
    use crate::app::Conn;
    let link::Core {
        open,
        own,
        all,
        host,
        wire,
        ..
    } = &mut seat.core;
    let mut view = Conn::<A, I> {
        out: net::Out {
            net: &mut own.net,
            keys: &mut open.keys,
            all,
            now: wire.pass.now,
            mail: &mut wire.out,
        },
        side: own.hold.side,
        wake: seat.wake,
        pass: &wire.pass,
        table: &mut *seat.table,
        opens: seat.streams.opens(),
        close: None,
        stop: Ok(()),
    };
    let due = open.app.run(host, &mut view);
    let (close, stop) = (view.close, view.stop);
    own.due = due.unwrap_or(timer::Due::NONE);
    own.net.draft.settle();
    if let Some(code) = close {
        use crate::app::Closed;
        return Err(Closed::Local(code).into());
    }
    Ok(caught(stop)?)
}

pub(in crate::endpoint) fn shakes<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    hands: &mut link::Hands<'_, 'd, A, I, N>,
) -> Result<Next, codec::Code> {
    let now = hands.wire.pass.now;
    let state = &mut hands.link.own.net;
    let stop = caught(state.shake(hands.wire))?;
    let mut clock = None;
    if let Some(net::Block::Clock(at)) = stop {
        clock = Some(at);
    }
    if !matches!(stop, Some(net::Block::Budget)) {
        clock = net::first(clock, state.crypto.due(&state.road.pace));
    }
    let mut due = hands.link.silence();
    if let Some(at) = clock {
        due = due.min(endpoint::until(at, now));
    }
    Ok(Next {
        due,
        more: matches!(stop, Some(net::Block::Enough)),
        dry: matches!(stop, Some(net::Block::Page)),
    })
}

pub(in crate::endpoint) fn last<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    hands: link::Hands<'_, 'd, A, I, N>,
    streams: &mut endpoint::Streams<'d, A, N>,
) -> Next {
    use crate::endpoint::link::Stage;
    let link::Hands {
        link: peer,
        all,
        host,
        wire,
    } = hands;
    let state = &mut peer.own.net;
    let mut dry = false;
    let mut due = timer::Due::NONE;
    match &mut peer.stage {
        Stage::Told(told) => {
            due = told.until;
            if told.heard == 0 || told.heard.is_power_of_two() {
                let how = (told.app, told.code);
                let result = if let Some(keys) = &mut told.keys {
                    let mut out = net::Out {
                        net: state,
                        keys,
                        all,
                        now: wire.pass.now,
                        mail: &mut wire.out,
                    };
                    out.tell(how)
                } else {
                    state.tell(how, &mut wire.out)
                };
                dry = matches!(result, Err(net::Stop::Block(net::Block::Page)));
            }
        }
        Stage::Over(until, _) => due = *until,
        Stage::Shakes(_) | Stage::Open(_) => {}
    }
    if let Some(app) = peer.stage.left() {
        use crate::endpoint::link::gone::all;
        if all(app, (&mut peer.own, &peer.table), host, streams, &wire.pass) {
            due = streams.due();
        } else {
            peer.stage.done();
            use dope::timer::Span;
            due = due.or(wire.pass.now.after(Span::ZERO));
        }
    }
    Next {
        due,
        more: false,
        dry,
    }
}
