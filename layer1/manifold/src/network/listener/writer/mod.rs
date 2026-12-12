use crate::{
    app::receive::Outcome,
    network::{
        conn::{event, slot::types},
        listener::{self, Receive, Resident, handler},
    },
};
use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::{life, route::Identity};
use std::ops::ControlFlow;

pub(in crate::network::listener) mod flow;
pub(in crate::network::listener) mod memory;
pub(in crate::network::listener) mod phase;
pub(in crate::network::listener) mod state;
pub(in crate::network::listener) mod timers;

pub(in crate::network::listener) fn received<'a, 'watch, 'w, 'd: 'w, ID, A>(
    mut resident: Resident<'a, 'w, 'd, ID, A>,
    recv: Receive<'a, 'w, 'd, ID, A>,
    next: Result<Outcome, event::Disposition>,
    call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A, impl listener::Capture>,
    egress: &mut listener::Egress<'w, 'd, ID, A>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> ControlFlow<()>
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let key = recv.rearm.key();
    let (output, queue) = egress.lanes.bind_mut(key);
    let (step, ended) = {
        let types::Entry {
            control: source,
            state,
        } = &mut **resident.get_mut();
        let scope = call.writer.scope(source, output, key, queue);
        phase::received(
            next,
            call.app.as_mut(),
            &mut state.conn,
            scope,
            &egress.flights,
            driver.context(),
        )
    };
    listener::raw::settle::<false, ID, A>(
        resident,
        recv,
        (step, ended),
        call,
        output,
        queue,
        driver,
    )
}
