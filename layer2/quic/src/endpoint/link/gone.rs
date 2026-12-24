use crate::{
    app,
    endpoint::{self, link},
};
use dope_manifold::{io, post};
use std::ops;

/// a turn for a closed stream whose work goes on
fn rest<'d, A: app::App<'d>, const N: usize>(
    app: &mut A,
    (own, table): (&mut link::Own<'d, A::Path>, &endpoint::Table<N>),
    host: &mut A::Host,
    place: endpoint::Stream<'_, 'd, A>,
    pass: &io::Pass<'d>,
) -> ops::ControlFlow<()> {
    use dope_manifold::io::{Gone, Input, Io, Seen, Step, Units};
    let Some(id) = table.id(place.at).or_else(|| table.held(place.at)) else {
        return ops::ControlFlow::Break(());
    };
    let hold = &mut own.hold;
    hold.id = id;
    let mut wire = Io {
        seen: Seen {
            ended: true,
            ..pass.into()
        },
        units: &mut Units::new(0),
        input: Input::new(&mut [], 0),
        out: Gone::default(),
    };
    let step = place.live.turn::<A::Pace, _>(app, hold, host, &mut wire);
    hold.say = None;
    match step {
        Ok(said) if said.pause.step == Step::Wait => ops::ControlFlow::Continue(()),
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
        wire,
        ..
    } = &mut seat.core;
    let table = &*seat.table;
    if let Some(place) = seat.streams.at(at)
        && rest(&mut open.app, (own, table), host, place, &wire.pass).is_break()
    {
        use crate::endpoint::link::turn::close;
        close(seat, at);
    }
}

#[cold]
pub(super) fn all<'d, A: app::App<'d>, const N: usize>(
    app: &mut A,
    (own, table): (&mut link::Own<'d, A::Path>, &endpoint::Table<N>),
    host: &mut A::Host,
    streams: &mut endpoint::Streams<'d, A, N>,
    pass: &io::Pass<'d>,
) -> bool {
    let mut round = streams.round(pass.now);
    while let Some(place) = streams.next(&mut round) {
        let at = place.at;
        if rest(app, (&mut *own, table), host, place, pass).is_break() {
            streams.close(at, host);
        }
    }
    streams.each().next().is_some()
}
