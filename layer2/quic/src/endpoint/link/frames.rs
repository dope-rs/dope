use crate::{
    app, codec, endpoint,
    endpoint::link::{self, fault, turn},
    stream,
};
use dope_manifold::post;

/// the slot of the stream a frame refers to
pub(super) enum Slot<'a, 'd, A: app::App<'d>> {
    At(endpoint::Stream<'a, 'd, A>),
    Old,
    Short,
}

pub(super) fn take<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
    codec::Part {
        id,
        offset,
        fin,
        bytes,
    }: codec::Part<'_>,
) -> Result<link::Took, fault::Fault<A::Error>> {
    use crate::{
        endpoint::link::{
            piece::Source,
            turn::{done, turn},
        },
        stream::News,
    };
    let core = &mut seat.core;
    let place = match slot(core, (seat.table, seat.streams), id, true)? {
        Slot::At(place) => place,
        Slot::Old => return Ok(link::Took::Whole),
        Slot::Short => return Ok(link::Took::Short),
    };
    let at = place.at;
    let flow = &mut *place.own;
    let (news, fresh) = flow.come.hear(offset, bytes, fin)?;
    let own = &mut *core.own;
    own.net.limits.credit.hear(fresh)?;
    let is_free = own.stuck & 1 << at == 0;
    if own.stuck != 0 {
        own.net.draft.left = 0;
    }
    let from = match news {
        News::Next { skip } if is_free && flow.come.held() == 0 => {
            if bytes.len() - skip > core.room.0 {
                return Ok(link::Took::Short);
            }
            Source::Hand(&mut bytes[skip..])
        }
        News::Old => {
            own.net.take(fresh)?;
            if flow.is_over() {
                turn::close(seat, at);
            }
            return Ok(link::Took::Whole);
        }
        News::Next { .. } | News::Later => {
            let held = flow.come.held();
            let result = (flow.come).keep(offset.get(), bytes, core.room.0, core.wire.pass.now);
            core.settle(held, flow.come.held());
            let Ok(is_more) = result else {
                return Ok(link::Took::Short);
            };
            if !is_free || !is_more && !flow.come.is_ended(0) {
                return Ok(link::Took::Whole);
            }
            Source::Kept
        }
    };
    let said = turn(core, seat.window, (place, id), from)?;
    done(seat, at, &said);
    Ok(link::Took::Whole)
}

pub(super) fn slot<'a, 'd, A: app::App<'d>, I, const N: usize>(
    core: &mut link::Core<'_, 'd, A, I>,
    (table, streams): (&mut endpoint::Table<N>, &'a mut endpoint::Streams<'d, A, N>),
    id: stream::Id,
    sends: bool,
) -> Result<Slot<'a, 'd, A>, codec::Code> {
    use crate::stream::Heard;
    let next = match table.hear(id, sends)? {
        Heard::Slot(at) => return Ok(streams.at(at).map_or(Slot::Old, Slot::At)),
        Heard::Old => return Ok(Slot::Old),
        Heard::New(next) => next,
    };
    let limit = core.own.net.limits.go(id.dir());
    for index in next..id.index() {
        let below = stream::Id::new(id.side(), id.dir(), index);
        let place = below.and_then(|below| open((table, streams), core.host, below, limit));
        if place.is_none() {
            return Ok(Slot::Short);
        }
    }
    Ok(open((table, streams), core.host, id, limit).map_or(Slot::Short, Slot::At))
}

fn open<'a, 'd, A: app::App<'d>, const N: usize>(
    (table, streams): (&mut endpoint::Table<N>, &'a mut endpoint::Streams<'d, A, N>),
    host: &mut A::Host,
    id: stream::Id,
    limit: Option<u64>,
) -> Option<endpoint::Stream<'a, 'd, A>> {
    use crate::stream::{Come, Flow, Go};
    let own = Flow {
        come: Come::new(A::DATA[0]),
        go: Go::new(limit),
    };
    let place = streams.open(own, host)?;
    table.put(id, place.at);
    Some(place)
}

pub(super) fn raise<'d, A: app::App<'d>, I, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
    id: stream::Id,
    limit: codec::Varint,
) -> Result<link::Took, codec::Code> {
    match slot(&mut seat.core, (seat.table, seat.streams), id, false)? {
        Slot::Short => return Ok(link::Took::Short),
        Slot::Old => {}
        Slot::At(place) => place.own.go.cap.raise(limit.get()),
    }
    Ok(link::Took::Whole)
}

pub(super) fn over<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
    (id, code): (stream::Id, codec::Varint),
    size: Option<codec::Varint>,
) -> Result<link::Took, fault::Fault<A::Error>> {
    let core = &mut seat.core;
    let mut place = match slot(core, (seat.table, seat.streams), id, size.is_some())? {
        Slot::At(place) => place,
        Slot::Old => return Ok(link::Took::Whole),
        Slot::Short => return Ok(link::Took::Short),
    };
    let at = place.at;
    let flow = &mut *place.own;
    let is_cut = size.is_none() || !flow.come.is_deaf();
    let now = core.wire.pass.now;
    let told = if let Some(size) = size {
        if flow.come.is_over() {
            return Ok(link::Took::Whole);
        }
        let held = flow.come.held();
        let (more, back) = flow.come.reset(size)?;
        core.settle(held, 0);
        core.own.net.limits.credit.hear(more)?;
        core.own.net.take(back)?;
        core.open.app.reset(core.host, now, id, code)
    } else {
        core.open.app.stop(core.host, now, id, code)
    };
    told.map_err(fault::Fault::App)?;
    if is_cut {
        use crate::endpoint::link::turn::{reset, stop};
        reset(core, flow, (at, id), code)?;
        stop(core, flow, id, code)?;
        let own = &mut *core.own;
        own.hold.id = id;
        if place
            .live
            .lost(&mut core.open.app, &mut own.hold, core.host)
            .is_continue()
        {
            seat.table.hold(at);
            return Ok(link::Took::Whole);
        }
    }
    if flow.is_over() {
        use crate::endpoint::link::turn::close;
        close(seat, at);
    } else if is_cut {
        seat.streams.end(at, core.host);
    }
    Ok(link::Took::Whole)
}
