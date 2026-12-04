use crate::network::wire::receive::reserve;
use dope_core::dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{Entry, Item, Report, Retryable, kind},
};
use o3::depot::arena::linked;
use std::{mem::MaybeUninit, ops::ControlFlow, task::Poll};

use dope_core::{
    Errno,
    driver::{
        life::Lifecycle,
        receive::{Absent, Exhausted, Registration},
        retained::flight,
        route::{self, Identity},
    },
    io::transfer::Len,
};
use o3::mem::slot::{self, Occupied};

use crate::network::{
    conn::{
        event::{Completion, ControlRecv, Disposition, ParkRecv},
        pool::{
            pending,
            recv::{Borrow, Rearm, input, storage::queue},
        },
        slot::{recv::Capture, types},
    },
    wire::{self, receive::Policy},
};
use queue::Ops as _;

pub(crate) fn control<
    'a,
    'event,
    'w,
    'd: 'w,
    const FRESH: bool,
    const EOF: bool,
    ID,
    W,
    M,
    C: 'a,
    T,
>(
    source: &mut types::Control<'w, 'd, ID, W>,
    recv: &mut Borrow<
        'a,
        'd,
        ID,
        <<<W as wire::Spec>::Receive as Policy<W>>::Reserve as reserve::Kind<W>>::Store<
            <M as input::Mode<W>>::Storage,
        >,
        C,
    >,
    pending: &pending::Queue<'d, ID>,
    value: Occupied<'event, Entry<flight::Complete<'d>, kind::Recv, Item<T>>>,
    driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Option<Disposition>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    T: Control<'d, EOF>,
{
    let token = value.token();
    let flow = value.flow();
    let (arm, end, paused, follows) =
        match observe::<FRESH, EOF, ID, W, T>(source, pending.bound(recv.rearm.key()), token, flow)
        {
            Ok(Some(state)) => state,
            Ok(None) => {
                if T::REPORT_STOP {
                    driver.received(token, flow, T::result(value.data()));
                }
                return None;
            }
            Err(cause) => {
                driver.received(token, flow, T::result(value.data()));
                drop(value);
                return Some(cause);
            }
        };
    match recv.storage.park::<true>(paused, follows) {
        ControlFlow::Continue(()) => {}
        ControlFlow::Break(Ok(vacant)) => {
            T::park(value.into_inner(), vacant);
            if source.engine.recv.has_cancel() {
                recv.rearm.queue();
            }
            return Some(Disposition::Parked(ParkRecv::Deferred));
        }
        ControlFlow::Break(Err(cause)) => {
            driver.received(token, flow, T::result(value.data()));
            drop(value);
            return Some(Disposition::Parked(ParkRecv::Failed(cause)));
        }
    }
    let (_, _, payload) = value.into_inner().into_batch();
    match T::apply::<FRESH, ID, W>(
        payload,
        source,
        &mut recv.rearm,
        token,
        flow,
        arm,
        end,
        driver,
    ) {
        Ok(Some(next)) => Some(Disposition::Control(next)),
        Ok(None) => None,
        Err(cause) => Some(cause),
    }
}

pub(crate) fn replay<
    'w,
    'd: 'w,
    const EOF: bool,
    ID: Identity + 'w,
    W: wire::Spec + 'd,
    M: input::Mode<W>,
    R,
    T: Control<'d, EOF>,
>(
    source: &mut types::Control<'w, 'd, ID, W>,
    recv: &mut Borrow<
        '_,
        'd,
        ID,
        <<W::Receive as Policy<W>>::Reserve as reserve::Kind<W>>::Store<M::Storage>,
        R,
    >,
    pending: &pending::Queue<'d, ID>,
    value: Entry<flight::Complete<'d>, kind::Recv, Item<T>>,
    driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Option<Disposition> {
    let mut backing = MaybeUninit::uninit();
    control::<false, EOF, ID, W, M, R, T>(
        source,
        recv,
        pending,
        slot::raw::Vacant::new(&mut backing).insert(value),
        driver,
    )
}

fn observe<
    'w,
    'd: 'w,
    const FRESH: bool,
    const EOF: bool,
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    T: Control<'d, EOF>,
>(
    control: &mut types::Control<'w, 'd, ID, W>,
    pending: pending::Handle<'_, 'd, ID>,
    token: route::Erased<'d, kind::Recv>,
    flow: Flow,
) -> Result<Option<(bool, bool, bool, bool)>, Disposition> {
    let close = control.io().is_closing();
    let stop = control.is_recv_done();
    let (mut arm, probe) = if FRESH {
        let Some(seen) = control.engine.recv.observe(token, flow, stop) else {
            return Err(Disposition::Drop);
        };
        (seen.rearm.is_needed(), seen.probe)
    } else {
        (control.engine.recv.is_armable(stop), false)
    };
    let end = !control.engine.recv.is_armed();
    if probe && !T::EXHAUSTED {
        control.engine.settle_probe().map_err(Disposition::Stale)?;
        arm = control.engine.recv.is_armable(stop);
    } else if probe {
        arm = !stop;
    }
    if close && end {
        pending.wake();
    }
    if stop && !T::FAILED {
        return Ok(None);
    }
    let close = close && !control.terminal.has_eof();
    let paused = control.terminal.has_eof()
        || (control.engine.recv.is_paused() && !close && !control.terminal.is_read_done());
    Ok(Some((arm, end, paused, FRESH && !close)))
}

pub(crate) trait Control<'d, const EOF: bool>: Sized {
    const EXHAUSTED: bool = false;
    const FAILED: bool = false;
    const REPORT_STOP: bool = true;

    fn result(&self) -> Result<Len, Errno>;

    fn park<R>(
        value: Entry<flight::Complete<'d>, kind::Recv, Item<Self>>,
        place: linked::raw::Vacant<Completion<'d, R>, linked::raw::Bound<'_, Completion<'d, R>>>,
    );

    fn apply<'w, const FRESH: bool, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
        self,
        control: &mut types::Control<'w, 'd, ID, W>,
        rearm: &mut Rearm<'_, 'd, ID>,
        token: route::Erased<'d, kind::Recv>,
        flow: Flow,
        arm: bool,
        end: bool,
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Option<ControlRecv>, Disposition>
    where
        'd: 'w;
}

impl<'d, const EOF: bool> Control<'d, EOF> for () {
    const REPORT_STOP: bool = false;

    fn result(&self) -> Result<Len, Errno> {
        if EOF {
            Ok(Len::ZERO)
        } else {
            Err(Errno::CANCELED)
        }
    }

    fn park<R>(
        value: Entry<flight::Complete<'d>, kind::Recv, Item<Self>>,
        place: linked::raw::Vacant<Completion<'d, R>, linked::raw::Bound<'_, Completion<'d, R>>>,
    ) {
        if EOF {
            place.append(Completion::Eof(value));
        } else {
            place.append(Completion::Cancelled(value));
        }
    }

    fn apply<'w, const FRESH: bool, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
        self,
        control: &mut types::Control<'w, 'd, ID, W>,
        rearm: &mut Rearm<'_, 'd, ID>,
        _token: route::Erased<'d, kind::Recv>,
        _flow: Flow,
        arm: bool,
        end: bool,
        _driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Option<ControlRecv>, Disposition>
    where
        'd: 'w,
    {
        if EOF {
            if !control.terminal.is_read_done() {
                <<W::Receive as Policy<W>>::Eof as Capture<W>>::capture(control);
                return Ok(Some(ControlRecv::Eof));
            }
        } else if end && control.io().is_closing() {
            return Ok(Some(ControlRecv::Cancelled));
        } else if arm {
            rearm.queue();
        }
        Ok(Some(ControlRecv::NoChunk))
    }
}

impl<'d, const EOF: bool> Control<'d, EOF> for Errno {
    const FAILED: bool = true;

    fn result(&self) -> Result<Len, Errno> {
        Err(*self)
    }

    fn park<R>(
        value: Entry<flight::Complete<'d>, kind::Recv, Item<Self>>,
        place: linked::raw::Vacant<Completion<'d, R>, linked::raw::Bound<'_, Completion<'d, R>>>,
    ) {
        place.append(Completion::Failed(value));
    }

    fn apply<'w, const FRESH: bool, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
        self,
        control: &mut types::Control<'w, 'd, ID, W>,
        _rearm: &mut Rearm<'_, 'd, ID>,
        _token: route::Erased<'d, kind::Recv>,
        _flow: Flow,
        _arm: bool,
        _end: bool,
        _driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Option<ControlRecv>, Disposition>
    where
        'd: 'w,
    {
        control.discard();
        Ok(Some(ControlRecv::Failed(self)))
    }
}

impl<'d, const EOF: bool> Control<'d, EOF> for Retryable {
    fn result(&self) -> Result<Len, Errno> {
        Err((*self).into())
    }

    fn park<R>(
        value: Entry<flight::Complete<'d>, kind::Recv, Item<Self>>,
        place: linked::raw::Vacant<Completion<'d, R>, linked::raw::Bound<'_, Completion<'d, R>>>,
    ) {
        place.append(Completion::Starved(value));
    }

    fn apply<'w, const FRESH: bool, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
        self,
        _control: &mut types::Control<'w, 'd, ID, W>,
        rearm: &mut Rearm<'_, 'd, ID>,
        token: route::Erased<'d, kind::Recv>,
        flow: Flow,
        arm: bool,
        _end: bool,
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Option<ControlRecv>, Disposition>
    where
        'd: 'w,
    {
        if arm {
            rearm.queue();
        }
        driver.received(token, flow, Err(self.into()));
        Ok(Some(ControlRecv::NoChunk))
    }
}

impl<'d, const EOF: bool> Control<'d, EOF> for Exhausted<'d> {
    const EXHAUSTED: bool = true;

    fn result(&self) -> Result<Len, Errno> {
        Err(Errno::NO_BUFFER_SPACE)
    }

    fn park<R>(
        value: Entry<flight::Complete<'d>, kind::Recv, Item<Self>>,
        place: linked::raw::Vacant<Completion<'d, R>, linked::raw::Bound<'_, Completion<'d, R>>>,
    ) {
        place.append(Completion::Exhausted(value));
    }

    fn apply<'w, const FRESH: bool, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
        self,
        control: &mut types::Control<'w, 'd, ID, W>,
        rearm: &mut Rearm<'_, 'd, ID>,
        token: route::Erased<'d, kind::Recv>,
        flow: Flow,
        arm: bool,
        end: bool,
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Option<ControlRecv>, Disposition>
    where
        'd: 'w,
    {
        let engine = &mut control.engine;
        if engine.recv.arm.has_waiter() || (!FRESH && !end) {
            if arm {
                rearm.queue();
            }
            return Ok(None);
        }
        if !arm {
            driver.received(token, flow, Err(Errno::NO_BUFFER_SPACE));
            return Ok(None);
        }
        let entry = match Registration::try_acquire(engine.ready_handle().target()) {
            Ok(entry) => entry,
            Err(Absent) => {
                driver.received(token, flow, Err(Errno::NO_BUFFER_SPACE));
                return Ok(None);
            }
        };
        match entry.exhausted(self) {
            Ok(Poll::Ready(trial)) => {
                if engine.recv.arm.probe().is_needed() {
                    trial.commit();
                    rearm.queue();
                }
            }
            Ok(Poll::Pending) => engine.recv.arm.wait(),
            Err((_, stale)) => {
                driver.received(token, flow, Err(Errno::NO_BUFFER_SPACE));
                return Err(Disposition::Stale(stale));
            }
        }
        Ok(Some(ControlRecv::NoChunk))
    }
}
