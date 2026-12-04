use std::task;

use crate::{
    app::{creation, receive::Failure},
    client::{app, close, conn, session},
    network::{
        conn::{
            egress::{self, metadata::Queue},
            pool::{pending, recv},
            slot::types,
        },
        wire::{self, domain, receive::Chunk},
    },
};
use dope_core::driver::{
    self,
    route::{Identity, table::conn::Capacity},
    schedule::{
        app::{Permit, Work},
        clock, ready,
    },
};
use o3::{
    base::marker::ThreadBound,
    mem::rc,
};

mod retained;
pub use retained::Retained;

pub trait Mode<'w, 'd: 'w, W, N, ID: Identity + 'd>: Sized
where
    W: wire::Spec + 'd,
    N: app::Application<'w, 'd, W, ID, Continuation = Self>,
{
    type Observation: session::Observation<'d, N, N::ConnState, ID>;
    type Input;
    type Pending;
    type Storage;

    const RESUMABLE: bool;

    fn wake(conn: &mut session::Connection<'w, 'd, ID, N, W>) -> task::Poll<()>;

    fn input(conn: &session::Connection<'w, 'd, ID, N, W>, queued: bool) -> session::Input;

    fn initialize<'phase>(
        app: &N,
        storage: &Self::Storage,
        phase: &'phase mut Option<conn::Attached<'d, session::Connection<'w, 'd, ID, N, W>>>,
        now: clock::Moment<'d>,
    ) -> Result<&'phase mut conn::Attached<'d, session::Connection<'w, 'd, ID, N, W>>, rc::Error>;

    fn prepare(
        app: &N,
        storage: &Self::Storage,
        capacity: Capacity,
    ) -> Result<(domain::Retained, domain::Resident), creation::Error>;

    fn receive<'turn>(
        app: &mut N,
        storage: &Self::Storage,
        conn: &mut session::Connection<'w, 'd, ID, N, W>,
        control: &mut types::Control<'w, 'd, ID, W>,
        close: &mut conn::Closing,
        requests: &mut conn::Work,
        rearm: &mut recv::Rearm<'_, 'd, ID>,
        pending: pending::Handle<'_, 'd, ID>,
        queued: bool,
        chunk: Chunk<'w, 'd, W>,
        receipt: <Self::Observation as session::Observation<'d, N, N::ConnState, ID>>::Receipt,
        work: Work<'turn, 'd>,
        id: conn::Id<'d, ID>,
        ready: ready::Target<'d>,
        sink: Queue<'_, 'd, N::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Failure>;

    fn resume<'turn>(
        app: &mut N,
        storage: &Self::Storage,
        conn: &mut session::Connection<'w, 'd, ID, N, W>,
        control: &mut types::Control<'w, 'd, ID, W>,
        close: &mut conn::Closing,
        requests: &mut conn::Work,
        rearm: &mut recv::Rearm<'_, 'd, ID>,
        pending: pending::Handle<'_, 'd, ID>,
        queued: bool,
        work: Work<'turn, 'd>,
        permit: Permit<'turn, 'd>,
        id: conn::Id<'d, ID>,
        ready: ready::Target<'d>,
        sink: Queue<'_, 'd, N::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Failure>;

    fn close<'turn>(
        app: &mut N,
        storage: &Self::Storage,
        conn: &mut session::Connection<'w, 'd, ID, N, W>,
        close: &mut conn::Packed,
        work: Work<'turn, 'd>,
        pending: pending::Handle<'_, 'd, ID>,
        id: conn::Id<'d, ID>,
        ready: ready::Target<'d>,
        sink: Queue<'_, 'd, N::Send>,
        request: close::Reason,
        driver: &mut driver::Local<'d>,
    ) -> task::Poll<()>;
}

pub struct Complete;

fn cleared<ID: Identity>(
    result: egress::Cleared,
    pending: pending::Handle<'_, '_, ID>,
) -> task::Poll<()> {
    match result {
        egress::Cleared::Done => task::Poll::Ready(()),
        egress::Cleared::Retry => {
            pending.wake();
            task::Poll::Pending
        }
        egress::Cleared::Waiting => task::Poll::Pending,
    }
}

impl<'w, 'd: 'w, ID, N, W> Mode<'w, 'd, W, N, ID> for Complete
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
    N: app::Owned<'w, 'd, W, ID>,
{
    type Observation = ();
    type Input = ();
    type Pending = ();
    type Storage = ();
    const RESUMABLE: bool = false;

    fn wake(_: &mut session::Connection<'w, 'd, ID, N, W>) -> task::Poll<()> {
        task::Poll::Pending
    }

    fn input(_: &session::Connection<'w, 'd, ID, N, W>, _: bool) -> session::Input {
        session::Input::Empty
    }

    fn initialize<'phase>(
        _: &N,
        _: &Self::Storage,
        phase: &'phase mut Option<conn::Attached<'d, session::Connection<'w, 'd, ID, N, W>>>,
        now: clock::Moment<'d>,
    ) -> Result<&'phase mut conn::Attached<'d, session::Connection<'w, 'd, ID, N, W>>, rc::Error>
    {
        Ok(phase.insert(conn::Attached {
            conn: session::Connection {
                input: (),
                _bound: ThreadBound::NEW,
                conn_state: N::ConnState::default(),
                continuation: (),
            },
            last_recv: now,
        }))
    }

    fn prepare(
        app: &N,
        _: &Self::Storage,
        capacity: Capacity,
    ) -> Result<(domain::Retained, domain::Resident), creation::Error> {
        let retained = app
            .retention()
            .capacity(capacity)
            .map_err(creation::Error::Config)?;
        Ok((retained, domain::Resident::ZERO))
    }

    fn receive<'turn>(
        app: &mut N,
        _: &(),
        _: &mut session::Connection<'w, 'd, ID, N, W>,
        _: &mut types::Control<'w, 'd, ID, W>,
        _: &mut conn::Closing,
        _: &mut conn::Work,
        _: &mut recv::Rearm<'_, 'd, ID>,
        _: pending::Handle<'_, 'd, ID>,
        _: bool,
        chunk: Chunk<'w, 'd, W>,
        _: (),
        _: Work<'turn, 'd>,
        id: conn::Id<'d, ID>,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, N::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Failure> {
        app.chunk(id, chunk, driver.region_token())
    }

    fn resume<'turn>(
        _: &mut N,
        _: &(),
        _: &mut session::Connection<'w, 'd, ID, N, W>,
        _: &mut types::Control<'w, 'd, ID, W>,
        _: &mut conn::Closing,
        _: &mut conn::Work,
        _: &mut recv::Rearm<'_, 'd, ID>,
        _: pending::Handle<'_, 'd, ID>,
        _: bool,
        _: Work<'turn, 'd>,
        _: Permit<'turn, 'd>,
        _: conn::Id<'d, ID>,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, N::Send>,
        _: &mut driver::Local<'d>,
    ) -> Result<(), Failure> {
        Ok(())
    }

    fn close<'turn>(
        app: &mut N,
        _: &(),
        _: &mut session::Connection<'w, 'd, ID, N, W>,
        _: &mut conn::Packed,
        work: Work<'turn, 'd>,
        pending: pending::Handle<'_, 'd, ID>,
        id: conn::Id<'d, ID>,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, N::Send>,
        request: close::Reason,
        driver: &mut driver::Local<'d>,
    ) -> task::Poll<()> {
        cleared(app.clear_recv(id, request, work, driver), pending)
    }
}
