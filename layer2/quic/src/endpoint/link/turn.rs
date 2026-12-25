use crate::{
    app, codec,
    endpoint::{
        self, link,
        link::{fault, piece, spout},
        net,
    },
    stream,
};
use dope_manifold::{io, post};

pub(super) enum Left {
    All,
    Theirs,
    None,
}

pub(super) struct Said {
    pub(super) block: Option<net::Block>,
    pub(super) is_spent: bool,
    left: Left,
}

/// handles consecutive whole streams; those answered at once never take a slot
#[inline(never)]
pub(super) fn wholes<'b, 'd, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
    mut rest: &'b mut [u8],
) -> Result<(link::Took, &'b mut [u8]), fault::Fault<A::Error>> {
    use crate::endpoint::link::frames::take;
    const { assert!(A::MTU as u32 <= A::DATA[0] && A::MTU as u32 <= A::DIAL.data[0]) }
    let link::Seat {
        core,
        table,
        streams,
        window,
        ..
    } = seat;
    let mut vacant = None;
    if core.own.stuck == 0 {
        vacant = streams.vacant(core.host, &(&core.wire.pass).into());
    }
    let Some(mut vacant) = vacant else {
        use crate::codec::Part;
        let kind = rest.first().copied().unwrap_or_default();
        let short = |_short| fault::Fault::Wire(codec::Code::Frame, kind);
        let (part, rest) = Part::read(rest).map_err(short)?;
        return Ok((take(seat, part)?, rest));
    };
    let now = core.wire.pass.now;
    let (top, mut way) = link::top::Top::split(core, window);
    let end = loop {
        use crate::{
            codec::Whole,
            stream::{Come, Go},
        };
        let Some(&kind @ (9 | 11)) = rest.first() else {
            break Ok(None);
        };
        let whole = Whole::read(rest);
        let Ok((Whole { id, bytes }, next)) = whole else {
            vacant.leave(top.host);
            return Err(fault::Fault::Wire(codec::Code::Frame, kind));
        };
        rest = next;
        let Some(first) = table.first(id) else {
            break Ok(Some(Whole { id, bytes }));
        };
        let size = bytes.len() as u64;
        let limits = &mut way.out.net.limits;
        if let Err(code) = limits.credit.hear(size) {
            break Err(code);
        }
        let mut go = Go::new(limits.go(id.dir()));
        top.hold.id = id;
        let mut wire = io::Io {
            seen: io::Seen {
                ended: true,
                ..top.pass.into()
            },
            units: &mut *top.units,
            input: io::Input::new(&mut *bytes, 0),
            out: spout::Spout::new(&mut way, (id, &mut go)),
        };
        let (said, turned) = vacant
            .turn((&mut *top.app, &mut *top.hold), top.host, &mut wire)
            .map_err(fault::Fault::App)?;
        let io::Io { input, mut out, .. } = wire;
        let (step, count) = (said.pause.step, input.at() as usize);
        let is_ended = matches!(step, io::Step::Close | io::Step::Rest);
        let is_usual = is_ended && top.hold.say.is_none();
        let told = if !is_usual {
            let read = if count == bytes.len() {
                link::Took::Whole
            } else {
                link::Took::Short
            };
            out.end((step, count, read), top.hold.say.take())
        } else if let link::Took::Short = out.last() {
            out.told((step, count, true), None)
        } else {
            vacant = turned.over(top.host);
            first.over();
            if let Err(code) = way.out.net.take(size) {
                break Err(code);
            }
            continue;
        };
        let told = match told {
            Ok(told) if !told.is_ended || go.end() != stream::End::Over => told,
            told => {
                vacant = turned.over(top.host);
                first.over();
                break told.and(way.out.net.take(size)).and(Ok(None));
            }
        };
        let mut came = io::Input::new(bytes, 0);
        let bytes = came.take(came.bytes().len()).unwrap_or_default();
        let from = (&came, &top.pass.into());
        let window = app::Limits::of::<A>(top.hold.side).data[0];
        let come = Come::whole(bytes, told.count, window, from);
        let own = stream::Flow { come, go };
        let place = turned.goes::<A::Pace>(own, (&said, now));
        let at = place.at;
        first.stay(at);
        let said = settle(core, place.own, (at, id), told)?;
        done(seat, at, &said);
        return Ok((link::Took::Whole, rest));
    };
    vacant.leave(top.host);
    let took = match end? {
        Some(whole) => take(seat, whole.into())?,
        None => link::Took::Whole,
    };
    Ok((took, rest))
}

pub(super) fn turn<'d, A: app::App<'d>, I: post::Post<'d>>(
    core: &mut link::Core<'_, 'd, A, I>,
    window: &mut [u8],
    (place, id): (endpoint::Stream<'_, 'd, A>, stream::Id),
    from: piece::Source<'_>,
) -> Result<Said, fault::Fault<A::Error>> {
    use crate::endpoint::link::piece::Piece;
    let flow = place.own;
    let stream::Flow { come, go } = flow;
    let (top, mut way) = link::top::Top::split(core, window);
    top.hold.id = id;
    top.hold.window = app::Limits::of::<A>(top.hold.side).data[0];
    let mut came = Piece { come, from };
    let mut wire = io::Io {
        seen: io::Seen {
            landed: came.landed(),
            ended: came.is_ended(),
            ..top.pass.into()
        },
        units: top.units,
        input: io::Input::new(came.front(), 0),
        out: spout::Spout::new(&mut way, (id, go)),
    };
    let step = match place
        .live
        .turn::<A::Pace, _>(top.app, top.hold, top.host, &mut wire)
    {
        Ok(said) => said.pause.step,
        Err(io::Cause::Protocol(error)) => return Err(fault::Fault::App(error)),
        Err(cause) => {
            let code = A::code(cause.as_ref());
            top.hold.reset(code);
            top.hold.stop(code);
            io::Step::Close
        }
    };
    let io::Io { input, out, .. } = wire;
    let count = input.at() as usize;
    let read = came.read(count, &top.pass.into());
    let told = out.end((step, count, read), top.hold.say.take())?;
    settle(core, flow, (place.at, id), told)
}

fn settle<'d, A: app::App<'d>, I: post::Post<'d>>(
    core: &mut link::Core<'_, 'd, A, I>,
    flow: &mut stream::Flow,
    (at, id): (usize, stream::Id),
    told: spout::Told,
) -> Result<Said, fault::Fault<A::Error>> {
    use crate::app::Say;
    let bit = 1u128 << at;
    let own = &mut *core.own;
    let Say {
        reset: mut cut,
        stop: mut code,
    } = told.say.unwrap_or_default();
    let mut said = Said {
        block: told.block,
        is_spent: matches!(told.step, io::Step::Spent),
        left: Left::None,
    };
    if told.count != 0 {
        own.net.take(told.count as u64)?;
    }
    if cut.is_none() && flow.is_over() {
        own.stuck &= !bit;
        return Ok(said);
    }
    let waits = matches!(told.step, io::Step::Room) && !told.is_ended;
    if waits && told.block.is_none() {
        if told.is_short {
            // the packets are open, only memory is missing: it hears so at once
            let spare = A::code(io::Cause::Spare);
            (cut, code) = (cut.or(Some(spare)), code.or(Some(spare)));
        } else {
            // only our window was full, so nobody else will call it: it goes on with the next pass
            said.is_spent = true;
        }
    }
    let holds = flow.go.is_behind() || flow.go.end() == stream::End::Last;
    if (waits || holds) && cut.is_none() {
        own.stuck |= bit;
    } else {
        own.stuck &= !bit;
    }
    if let Some(limit) = flow.come.grant(own.hold.window) {
        use crate::codec::Limit;
        let limit = Limit::Stream(id, codec::Varint::most(limit));
        own.net.draft.owe(codec::Frame::Max(limit))?;
    }
    if let Some(code) = cut {
        reset(core, flow, (at, id), code)?;
    }
    if told.is_ended || code.is_some() {
        let code = code.unwrap_or_else(|| A::code(io::Cause::Done));
        stop(core, flow, id, code)?;
    }
    if !flow.is_over() {
        said.left = if told.is_ended {
            Left::Theirs
        } else {
            Left::All
        };
    }
    Ok(said)
}

pub(super) fn done<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
    at: usize,
    said: &Said,
) {
    match said.left {
        Left::None => close(seat, at),
        Left::Theirs => seat.streams.end(at, seat.core.host),
        Left::All => {}
    }
}

pub(super) fn close<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
    at: usize,
) {
    seat.streams.close(at, seat.core.host);
    seat.table.free(at);
}

pub(super) fn reset<'d, A: app::App<'d>, I>(
    core: &mut link::Core<'_, 'd, A, I>,
    flow: &mut stream::Flow,
    (at, id): (usize, stream::Id),
    code: codec::Varint,
) -> Result<(), codec::Code> {
    let go = &mut flow.go;
    if matches!(go.end(), stream::End::Over | stream::End::Cut(_)) {
        return Ok(());
    }
    core.own.stuck &= !(1 << at);
    let net = &mut core.own.net;
    let size = codec::Varint::most(go.cut(net.packets.next));
    net.packets.gone.push(id);
    net.draft.owe(codec::Frame::Reset { id, code, size })
}

pub(super) fn stop<'d, A: app::App<'d>, I>(
    core: &mut link::Core<'_, 'd, A, I>,
    flow: &mut stream::Flow,
    id: stream::Id,
    code: codec::Varint,
) -> Result<(), codec::Code> {
    let come = &mut flow.come;
    if come.is_over() || come.is_deaf() || come.is_mute() {
        return Ok(());
    }
    let is_whole = come.is_ended(0);
    let net = &mut core.own.net;
    net.take(come.quit())?;
    if !is_whole {
        net.draft.owe(codec::Frame::Stop { id, code })?;
    }
    Ok(())
}

pub(super) fn again<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
    at: usize,
) -> Result<Option<net::Block>, fault::Fault<A::Error>> {
    let core = &mut seat.core;
    let (Some(place), Some(id)) = (seat.streams.at(at), seat.table.id(at)) else {
        return Ok(None);
    };
    let flow = &mut *place.own;
    let ended = flow.go.end() == stream::End::Last;
    if flow.go.is_behind() || ended {
        let kept = flow.go.pull();
        let mut rest = kept.as_ref();
        let sent = core.out().stream(&mut flow.go, id, &mut rest, ended);
        let count = kept.as_ref().len() - rest.len();
        flow.go.back(kept, count);
        use crate::endpoint::net::Stop;
        if let Err(block) = Stop::block(sent)? {
            return Ok(Some(block));
        }
    }
    core.own.stuck &= !(1 << at);
    let said = if ended {
        Said {
            block: None,
            is_spent: false,
            left: if flow.is_over() {
                Left::None
            } else {
                Left::All
            },
        }
    } else {
        turn(core, seat.window, (place, id), piece::Source::Kept)?
    };
    done(seat, at, &said);
    Ok(said.block)
}
