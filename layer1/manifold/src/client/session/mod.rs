use dope_core::driver::{
    self,
    route::{Identity, KeyTag},
    schedule,
};
use o3::{base::marker::ThreadBound, buffer::resident};

use crate::{
    client::{app, conn},
    network::{connection::egress, wire},
};

use response::work;

pub mod codec;
pub mod ingress;
pub mod response;

pub struct Connection<'w, 'd: 'w, ID, N, W>
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
    N: app::Application<'w, 'd, W, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, W, N, ID>,
{
    input: <N::Continuation as app::resume::Mode<'w, 'd, W, N, ID>>::Input,
    _bound: ThreadBound,
    pub(in crate::client) conn_state: N::ConnState,
    pub(in crate::client) continuation:
        <N::Continuation as app::resume::Mode<'w, 'd, W, N, ID>>::Pending,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Input {
    Empty,
    Partial,
    Yield,
    Blocked,
}

pub trait Parser<'w, 'd: 'w, W, ID: Identity + 'd = KeyTag<0>>:
    app::Application<'w, 'd, W, ID, Continuation = app::resume::Retained>
where
    W: wire::Spec + 'd,
{
    type Codec: codec::Codec;
    type Pending;

    fn codec(&self) -> &Self::Codec;

    fn decode<A: work::Admission>(
        &mut self,
        conn: &mut Connection<'w, 'd, ID, Self, W>,
        id: conn::Id<'d, ID>,
        budget: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        ready: schedule::ready::Target<'d>,
        sink: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, crate::app::receive::Failure>;

    fn decode_eof<A: work::Admission>(
        &mut self,
        conn: &mut Connection<'w, 'd, ID, Self, W>,
        id: conn::Id<'d, ID>,
        budget: &resident::Budget<'d>,
        work: &mut A,
        close: &impl crate::client::close::Request,
        ready: schedule::ready::Target<'d>,
        sink: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, crate::app::receive::Failure>;

    fn resume<A: work::Admission>(
        &mut self,
        _: &mut Connection<'w, 'd, ID, Self, W>,
        _: conn::Id<'d, ID>,
        _: &mut A,
        _: &impl crate::client::close::Request,
        _: schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
    }
}
