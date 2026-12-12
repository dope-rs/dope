use std::task;

use crate::{
    app::{creation, receive::Failure},
    client::{Destination, app, close, conn, session},
    network::{
        conn::{
            egress,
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
        clock,
    },
};
use o3::{base::marker::ThreadBound, buffer::storage::provided, mem::rc};

mod retained;
pub use retained::Retained;

type Active<'a, 'w, 'd, ID, N, W> = (
    &'a mut N,
    &'a <<N as app::Application<'w, 'd, W, ID>>::Continuation as Mode<'w, 'd, W, N, ID>>::Storage,
    &'a mut session::Connection<'w, 'd, ID, N, W>,
);
type Ingress<'a, 'r, 'w, 'd, ID, W> = (
    &'a mut types::Control<'w, 'd, ID, W>,
    &'a mut conn::Closing,
    &'a mut conn::Work,
    &'a mut recv::Rearm<'r, 'd, ID>,
    pending::Handle<'a, 'd, ID>,
    bool,
);

pub trait Mode<'w, 'd: 'w, W, N, ID: Identity + 'd>: Sized
where
    W: wire::Spec + 'd,
    N: app::Application<'w, 'd, W, ID, Continuation = Self>,
{
    type Observation: session::Observation<'d, N, N::ConnState, ID>;
    type Input;
    type Pending;
    type Storage;
    type Bill: provided::raw::Bill + 'w;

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

    fn receive<'turn, const FRESH: bool>(
        active: Active<'_, 'w, 'd, ID, N, W>,
        ingress: Ingress<'_, '_, 'w, 'd, ID, W>,
        chunk: Chunk<'w, 'd, W, Self::Bill>,
        receipt: <Self::Observation as session::Observation<'d, N, N::ConnState, ID>>::Receipt,
        work: Work<'turn, 'd>,
        output: Destination<'_, 'd, N::Send, ID>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Failure>;

    fn resume<'turn>(
        active: Active<'_, 'w, 'd, ID, N, W>,
        ingress: Ingress<'_, '_, 'w, 'd, ID, W>,
        work: Work<'turn, 'd>,
        permit: Permit<'turn, 'd>,
        output: Destination<'_, 'd, N::Send, ID>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Failure>;

    fn close<'turn>(
        active: Active<'_, 'w, 'd, ID, N, W>,
        close: &mut conn::Packed,
        work: Work<'turn, 'd>,
        pending: pending::Handle<'_, 'd, ID>,
        output: Destination<'_, 'd, N::Send, ID>,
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
    type Bill = provided::raw::Open;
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

    fn receive<'turn, const FRESH: bool>(
        (app, _, _): Active<'_, 'w, 'd, ID, N, W>,
        _: Ingress<'_, '_, 'w, 'd, ID, W>,
        chunk: Chunk<'w, 'd, W, Self::Bill>,
        _: (),
        _: Work<'turn, 'd>,
        Destination { id, .. }: Destination<'_, 'd, N::Send, ID>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Failure> {
        app.chunk(id, chunk, driver.region_token())
    }

    fn resume<'turn>(
        _: Active<'_, 'w, 'd, ID, N, W>,
        _: Ingress<'_, '_, 'w, 'd, ID, W>,
        _: Work<'turn, 'd>,
        _: Permit<'turn, 'd>,
        _: Destination<'_, 'd, N::Send, ID>,
        _: &mut driver::Local<'d>,
    ) -> Result<(), Failure> {
        Ok(())
    }

    fn close<'turn>(
        (app, _, _): Active<'_, 'w, 'd, ID, N, W>,
        _: &mut conn::Packed,
        work: Work<'turn, 'd>,
        pending: pending::Handle<'_, 'd, ID>,
        Destination { id, .. }: Destination<'_, 'd, N::Send, ID>,
        request: close::Reason,
        driver: &mut driver::Local<'d>,
    ) -> task::Poll<()> {
        cleared(app.clear_recv(id, request, work, driver), pending)
    }
}
