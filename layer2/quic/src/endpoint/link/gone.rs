use crate::{
    app,
    endpoint::{self, link},
};
use dope_manifold::post;
use std::ops;

/// a turn for a closed stream whose work goes on
fn rest<'d, A: app::App<'d>, const N: usize>(
    app: &mut A,
    (own, table): (&mut link::Own<'d, A::Path>, &endpoint::Table<N>),
    host: &mut A::Host,
    place: endpoint::Stream<'_, 'd, A>,
    mut wire: dope_manifold::io::Gone<'d, A::Load>,
) -> ops::ControlFlow<()> {
    use dope_manifold::io::Step;
    let Some(id) = table.id(place.at).or_else(|| table.held(place.at)) else {
        return ops::ControlFlow::Break(());
    };
    let hold = &mut own.hold;
    hold.id = id;
    let step = place.live.turn::<A::Pace, _>(app, hold, host, &mut wire);
    hold.say = None;
    match step {
        Ok(said) if said.step() == Step::Wait => ops::ControlFlow::Continue(()),
        _ => ops::ControlFlow::Break(()),
    }
}

#[cold]
pub(super) fn held<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    seat: &mut link::Seat<'_, 'd, A, I, N>,
    at: usize,
) {
    use crate::endpoint::link::Core;
    let Core {
        open,
        own,
        host,
        io,
        ..
    } = &mut seat.core;
    let wire = dope_manifold::io::Gone::new(io.now(), io.wake());
    let table = &*seat.table;
    if let Some(place) = seat.streams.at(at)
        && rest(&mut open.app, (own, table), host, place, wire).is_break()
    {
        use crate::endpoint::link::turn::close;
        close(seat, at);
    }
}

#[cold]
pub(super) fn all<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    app: &mut A,
    (own, table): (&mut link::Own<'d, A::Path>, &endpoint::Table<N>),
    host: &mut A::Host,
    streams: &mut endpoint::Streams<'d, A, N>,
    io: &I,
) -> bool {
    let mut round = streams.round(io.now());
    while let Some(place) = streams.next(&mut round) {
        let at = place.at;
        let wire = dope_manifold::io::Gone::new(io.now(), io.wake());
        if rest(app, (&mut *own, table), host, place, wire).is_break() {
            streams.close(at, host);
        }
    }
    streams.each().next().is_some()
}
