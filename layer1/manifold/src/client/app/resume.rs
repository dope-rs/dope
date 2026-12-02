use dope_core::driver::{
    self,
    route::{Identity, table::conn::Capacity},
    schedule,
};
use o3::mem::rc;

use crate::{
    app::{creation, receive::Failure},
    client::{self, app, conn, session},
    network::{
        connection::{
            egress,
            pool::{pending, recv},
            slot::types,
        },
        wire::{self, domain},
    },
};

pub trait Mode<'w, 'd: 'w, W, N, ID: Identity + 'd>: Sized
where
    W: wire::Spec + 'd,
    N: app::Application<'w, 'd, W, ID, Continuation = Self>,
{
    type Input;
    type Pending;
    type Storage;

    const RESUMABLE: bool;

    fn wake(conn: &mut session::Connection<'w, 'd, ID, N, W>) -> bool;

    fn input(conn: &session::Connection<'w, 'd, ID, N, W>, queued: bool) -> session::Input;

    fn initialize<'phase>(
        app: &N,
        storage: &Self::Storage,
        phase: &'phase mut Option<conn::state::Attached<'d, session::Connection<'w, 'd, ID, N, W>>>,
        now: schedule::clock::Moment<'d>,
    ) -> Result<
        &'phase mut conn::state::Attached<'d, session::Connection<'w, 'd, ID, N, W>>,
        rc::Error,
    >;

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
        requests: &mut conn::state::Work,
        rearm: &mut recv::Rearm<'_, 'd, ID>,
        pending: pending::Handle<'_, 'd, ID>,
        queued: bool,
        chunk: wire::receive::Chunk<'w, 'd, W>,
        receipt: N::Receipt,
        work: schedule::app::Work<'turn, 'd>,
        id: conn::Id<'d, ID>,
        ready: schedule::ready::Target<'d>,
        sink: egress::Queue<'_, 'd, N::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Failure>;

    fn resume<'turn>(
        app: &mut N,
        storage: &Self::Storage,
        conn: &mut session::Connection<'w, 'd, ID, N, W>,
        control: &mut types::Control<'w, 'd, ID, W>,
        close: &mut conn::Closing,
        requests: &mut conn::state::Work,
        rearm: &mut recv::Rearm<'_, 'd, ID>,
        pending: pending::Handle<'_, 'd, ID>,
        queued: bool,
        work: schedule::app::Work<'turn, 'd>,
        permit: schedule::app::Permit<'turn, 'd>,
        id: conn::Id<'d, ID>,
        ready: schedule::ready::Target<'d>,
        sink: egress::Queue<'_, 'd, N::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Failure>;

    fn close<'turn>(
        app: &mut N,
        storage: &Self::Storage,
        conn: &mut session::Connection<'w, 'd, ID, N, W>,
        close: &mut conn::closing::Packed,
        work: schedule::app::Work<'turn, 'd>,
        pending: pending::Handle<'_, 'd, ID>,
        id: conn::Id<'d, ID>,
        ready: schedule::ready::Target<'d>,
        sink: egress::Queue<'_, 'd, N::Send>,
        requested: client::close::Reason,
        driver: &mut driver::Local<'d>,
    ) -> bool;
}

pub struct Complete;
pub struct Retained;
