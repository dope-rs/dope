//! Codec and ingress behavior for one service-bound endpoint.

use bindings::endpoint::State;
use dope_core::driver::route::Identity;
use dope_net::link::egress::data;
use o3::{
    base::cell::region,
    buffer::{self, hold, resident},
};

use crate::{
    client::{
        app::{self, connect, failure, request},
        close, conn,
        session::{self, codec, codec::staging, response},
    },
    service::bindings,
};

pub trait Spec<'life, 'd: 'life, P: ?Sized, ID: Identity, const MAX: usize>: Sized {
    type Codec: codec::Codec;
    type Requests: request::Mode;
    type Response: response::Plan;
    type Connect: connect::Mode;
    type ConnState: Default;
    type Failure: failure::Mode;
    type Receipt: Default;
    type Send: data::raw::Payload<'d>;

    fn codec<'a>(owner: &'a State<'life, 'd, P, Self, ID, MAX>) -> &'a Self::Codec;

    fn receipt(
        _: &State<'life, 'd, P, Self, ID, MAX>,
        _: conn::Id<'d, ID>,
        _: &Self::ConnState,
        _: &region::Token<region::Identity<'d>>,
    ) -> Self::Receipt {
        Self::Receipt::default()
    }

    fn received(
        _: &mut State<'life, 'd, P, Self, ID, MAX>,
        _: Self::Receipt,
        _: bool,
        _: &mut session::Context<'_, 'life, 'd, P, Self, ID, MAX>,
    ) {
    }

    fn mode(
        _: &State<'life, 'd, P, Self, ID, MAX>,
        _: conn::Id<'d, ID>,
        _: &Self::ConnState,
    ) -> session::ReceiveMode {
        session::ReceiveMode::Framed
    }

    /// Registers release-driven retry of unchanged ingress for this generation.
    fn stalled(
        _: &mut State<'life, 'd, P, Self, ID, MAX>,
        _: &crate::app::receive::Failure,
        _: &mut session::Context<'_, 'life, 'd, P, Self, ID, MAX>,
    ) -> session::Blocking {
        session::Blocking::Unsupported
    }

    fn duplex<R: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume>(
        _: &mut State<'life, 'd, P, Self, ID, MAX>,
        _: &mut R,
        _: &resident::Budget<'d>,
        ctx: &mut session::Context<'_, 'life, 'd, P, Self, ID, MAX>,
    ) -> session::Duplex {
        ctx.request(close::Directive::reconnect(close::Reason::Protocol));
        session::Duplex::Close
    }

    fn finish(
        _: &mut State<'life, 'd, P, Self, ID, MAX>,
        _: close::Reason,
        _: &mut session::Context<'_, 'life, 'd, P, Self, ID, MAX>,
    ) -> session::Settlement {
        session::Settlement::Ready
    }

    fn eof(
        _: &mut State<'life, 'd, P, Self, ID, MAX>,
        _: &mut session::Context<'_, 'life, 'd, P, Self, ID, MAX>,
    ) -> app::Eof {
        app::Eof::Close
    }

    fn decode<S>(
        owner: &mut State<'life, 'd, P, Self, ID, MAX>,
        conn: conn::Id<'d, ID>,
        storage: &mut <Self::Codec as codec::Codec>::Storage<S>,
        state: &mut <Self::Codec as codec::Codec>::State<'d>,
        budget: &resident::Budget<'d>,
        limit: staging::Limit,
        ctx: &mut session::Context<'_, 'life, 'd, P, Self, ID, MAX>,
    ) -> codec::Step<<Self::Response as response::Plan>::Delivery>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume;

    fn decode_eof<S>(
        owner: &mut State<'life, 'd, P, Self, ID, MAX>,
        input: &mut (
            <Self::Codec as codec::Codec>::Storage<S>,
            <Self::Codec as codec::Codec>::State<'d>,
        ),
        budget: &resident::Budget<'d>,
        limit: staging::Limit,
        ctx: &mut session::Context<'_, 'life, 'd, P, Self, ID, MAX>,
    ) -> Result<
        codec::Finish<<Self::Response as response::Plan>::Delivery>,
        <Self::Response as response::Plan>::Delivery,
    >
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume;
}
