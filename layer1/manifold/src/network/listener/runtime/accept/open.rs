use crate::network::conn::Cause;
use crate::network::listener::sealed;
use crate::{
    app::receive,
    network::{
        conn::setup,
        listener::{self, conn, handler, native, topology},
    },
};
use dope_core::{
    dope_sys::io::reactor::event::{Report, kind},
    driver::{
        life,
        route::{self, Identity},
        schedule,
    },
    io::event::Entry,
    io::event::Member,
};

type Tuning<'event, 'd, K> =
    Member<'event, 'd, Entry<'d, kind::Tuning, Result<u32, dope_core::Errno>>, K>;
use std::{ops::ControlFlow, pin};

pub(in crate::network::listener) fn tune<
    'event,
    'watch,
    'w,
    'd: 'w,
    P: topology::Spec<'w, 'd>,
    K: route::Selection,
>(
    root: pin::Pin<&mut listener::Listener<'watch, 'w, 'd, P>>,
    member: Tuning<'event, 'd, K>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Result<(), Tuning<'event, 'd, K>>
where
    P::App: handler::Application<'w, 'd, P::Id, Native = native::Fixed>,
{
    let done = member.get();
    let this = root.project();
    let parsed = match this.owner.pool.keys.parse(done.token()) {
        Ok(key) => key,
        Err(_) => return Err(member),
    };
    let (slab, egress, mut call) = listener::Dispatch::parts(this, turn);
    let mut row = match slab.try_row(parsed.connection()) {
        Ok(row) => row,
        Err(_) => return Err(member),
    };
    let ((native, (_, fields)), _) = row.get_mut();
    let done = setup::tuned(native, done, fields.engine.is_closing());
    if matches!(done, setup::Completion::Stale) {
        return Err(member);
    }
    let (resident, recv) = row.select();
    let key = recv.rearm.key();
    let (output, queue) = egress.lanes.bind_mut(key);
    if matches!(done, setup::Completion::Ready) {
        let ((native, _), _) = resident.get();
        native.ready_handle().set_target(key.target().dispatch());
        finish(resident, recv, &mut call, output, queue, driver);
        return Ok(());
    }
    if let setup::Completion::Failed(error) = done {
        output.fail(conn::Failure::Tuning(error));
    }
    let _ = sealed::finish::<false, P::Id, P::App>(
        resident,
        recv,
        (true, false),
        &mut call,
        output,
        queue,
        driver,
    );
    Ok(())
}

pub(super) fn finish<'a, 'watch, 'w, 'd: 'w, ID, A>(
    mut resident: listener::Resident<'a, 'w, 'd, ID, A>,
    mut recv: listener::Receive<'a, 'w, 'd, ID, A>,
    call: &mut listener::Dispatch<
        '_,
        'watch,
        'w,
        'd,
        impl topology::Spec<'w, 'd, Id = ID, App = A>,
    >,
    output: &mut conn::Control<'d, ID, A::Egress, A::EgressTag>,
    queue: listener::Queue<'_, 'd, ID, A::Egress, A::EgressTag, A::EgressMode>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let key = recv.rearm.key();
    let step = 'accept: {
        let conn = resident.get_mut();
        let (source, (app_conn, _)) = conn;
        let now = driver.driver_ref().clock().now();
        call.writer.timers.open(source, now);
        let scope = call.writer.scope_owned(source, output, key, queue, true);
        match A::accept(call.app.as_mut(), app_conn, scope) {
            receive::Outcome::CloseAfter => {
                let (_, (_, fields)) = source;
                fields.close_after(Cause::Handler);
            }
            receive::Outcome::Failed(cause) => {
                output.fail(conn::Failure::Application(cause));
                break 'accept ControlFlow::Break(true);
            }
            receive::Outcome::Continue => {}
        }
        match recv
            .rearm
            .submit(conn, call.writer.flights, driver.context())
        {
            Ok(()) => ControlFlow::Continue(None),
            Err(failure) => {
                output.fail(conn::Failure::Submit(failure));
                ControlFlow::Break(true)
            }
        }
    };
    let _ =
        sealed::settle::<false, ID, A>(resident, recv, (step, false), call, output, queue, driver);
}
