pub mod batch;
mod dispatch;
mod entry;

pub use dispatch::{Dispatch, Member, Retained, Selected};

pub type Occupied<'event, 'd> = o3::mem::slot::Occupied<'event, super::Event<'d>>;

pub mod file;
pub mod net;

use file::{open, read, sync, write};
use net::{accept, connect, recv, send, socket, tuning};

pub(crate) const RECV_DATA: u8 = 1;

#[repr(u8)]
pub enum Kind<'d> {
    Accept(accept::Completion<'d>),
    RecvData(recv::Data<'d>) = RECV_DATA,
    RecvEof(recv::Completion<'d>),
    RecvCancelled(recv::Completion<'d>),
    RecvExhausted(
        recv::Completion<'d, crate::driver::route::Route, crate::driver::receive::Exhausted<'d>>,
    ),
    RecvStarved(recv::Completion<'d, crate::driver::route::Route, recv::Retryable>),
    RecvFailed(recv::Completion<'d, crate::driver::route::Route, crate::Errno>),
    Send(send::Completion<'d>),
    SendOwned(send::Owned<'d>),
    Socket(socket::Completion<'d>),
    Tuning(tuning::Completion<'d>),
    Connect(connect::Completion<'d>),
    Open(open::Completion<'d>),
    Write(write::Completion<'d>),
    Read(read::Completion<'d>),
    Sync(sync::Completion<'d>),
}
