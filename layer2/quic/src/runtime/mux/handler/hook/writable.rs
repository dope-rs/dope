use std::{mem, pin};

use crate::conn::id;
use crate::runtime::mux::handler::Handler;
use crate::stream;

pub struct On;
pub struct Off;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Receipt {
    Idle,
    Ready,
}

/// Coalesces retry interest until its owner explicitly consumes the receipt.
pub trait Interest: Sized {
    type State;
    type Hook<'d, H, const DOMAIN: u8, B, I>: Mode<'d, H, DOMAIN, B, I, Interest = Self>
    where
        H: Sink<'d, DOMAIN, B, I>,
        B: stream::Recv,
        I: id::Temporal;

    const EMPTY: Self::State;

    fn exchange(state: &mut Self::State, next: Receipt) -> Receipt;
    fn is_pending(state: &Self::State) -> bool;
}

impl Interest for On {
    type State = bool;
    type Hook<'d, H, const DOMAIN: u8, B, I>
        = Self
    where
        H: Sink<'d, DOMAIN, B, I>,
        B: stream::Recv,
        I: id::Temporal;

    const EMPTY: Self::State = false;

    fn exchange(state: &mut Self::State, next: Receipt) -> Receipt {
        if mem::replace(state, next == Receipt::Ready) {
            Receipt::Ready
        } else {
            Receipt::Idle
        }
    }

    fn is_pending(state: &Self::State) -> bool {
        *state
    }
}

impl Interest for Off {
    type State = ();
    type Hook<'d, H, const DOMAIN: u8, B, I>
        = Self
    where
        H: Sink<'d, DOMAIN, B, I>,
        B: stream::Recv,
        I: id::Temporal;

    const EMPTY: Self::State = ();

    fn exchange(_: &mut Self::State, _: Receipt) -> Receipt {
        Receipt::Idle
    }

    fn is_pending(_: &Self::State) -> bool {
        false
    }
}

pub trait Sink<'d, const DOMAIN: u8, B, I>: Handler<'d, DOMAIN, B, I>
where
    B: stream::Recv,
    I: id::Temporal,
{
    fn writable(self: pin::Pin<&mut Self>);
    fn has_writable(&self) -> bool;
    fn clear(self: pin::Pin<&mut Self>);
}

/// Endpoint staging receipts are independent of socket instrumentation.
pub trait Mode<'d, H, const DOMAIN: u8, B, I>
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    type Interest: Interest;

    fn arm(handler: pin::Pin<&mut H>);
    fn clear(handler: pin::Pin<&mut H>);

    fn is_pending(handler: &H) -> bool;
}

impl<'d, H, const DOMAIN: u8, B, I> Mode<'d, H, DOMAIN, B, I> for On
where
    H: Sink<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    type Interest = Self;

    fn arm(handler: pin::Pin<&mut H>) {
        H::writable(handler);
    }

    fn clear(handler: pin::Pin<&mut H>) {
        H::clear(handler);
    }

    fn is_pending(handler: &H) -> bool {
        handler.has_writable()
    }
}

impl<'d, H, const DOMAIN: u8, B, I> Mode<'d, H, DOMAIN, B, I> for Off
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    type Interest = Self;

    fn arm(_: pin::Pin<&mut H>) {}

    fn clear(_: pin::Pin<&mut H>) {}

    fn is_pending(_: &H) -> bool {
        false
    }
}
