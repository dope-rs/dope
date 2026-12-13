use std::{convert::Infallible, mem, task::Poll};

use dope_core::driver::{self, route::Identity};

use crate::client::{close, conn};

pub mod work;

pub trait Resume<'d, N, S, ID: Identity + 'd>: Sized {
    fn resume<A: work::Admission>(
        pending: Ready<'_, Self>,
        app: &mut N,
        state: &mut S,
        id: conn::Id<'d, ID>,
        work: &mut A,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    );
}

impl<'d, N, S, ID: Identity + 'd> Resume<'d, N, S, ID> for Infallible {
    fn resume<A: work::Admission>(
        mut pending: Ready<'_, Self>,
        _: &mut N,
        _: &mut S,
        _: conn::Id<'d, ID>,
        _: &mut A,
        _: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) {
        match *pending.get_mut() {}
    }
}

#[derive(Default)]
pub enum Pending<P> {
    #[default]
    Idle,
    InputReady,
    InputBlocked,
    Value(Poll<()>, P),
}

const _: () = {
    assert!(mem::size_of::<Pending<Infallible>>() == 1);
    assert!(mem::size_of::<Pending<()>>() == 1);
};

impl<P> Pending<P> {
    pub fn ready(&mut self, value: P) -> Ready<'_, P> {
        *self = Self::Value(Poll::Ready(()), value);
        Ready(self)
    }

    pub(in crate::client) fn status(&self) -> Option<Poll<()>> {
        match self {
            Self::Idle => None,
            Self::InputReady => Some(Poll::Ready(())),
            Self::InputBlocked => Some(Poll::Pending),
            Self::Value(status, _) => Some(*status),
        }
    }

    pub(in crate::client) fn poll_resume(&mut self) -> Poll<Option<Ready<'_, P>>> {
        match self {
            Self::Value(Poll::Ready(()), _) => return Poll::Ready(Some(Ready(self))),
            Self::InputBlocked | Self::Value(Poll::Pending, _) => return Poll::Pending,
            Self::InputReady => *self = Self::Idle,
            Self::Idle => {}
        }
        Poll::Ready(None)
    }

    pub(in crate::client) fn wake(&mut self) -> Poll<()> {
        match self {
            Self::InputBlocked => *self = Self::InputReady,
            Self::Value(status @ Poll::Pending, _) => *status = Poll::Ready(()),
            _ => return Poll::Pending,
        }
        Poll::Ready(())
    }

    pub fn block(&mut self) {
        match self {
            Self::Value(status, _) => *status = Poll::Pending,
            Self::InputBlocked => {}
            Self::Idle | Self::InputReady => *self = Self::InputBlocked,
        }
    }
}

#[repr(transparent)]
pub struct Ready<'a, P>(&'a mut Pending<P>);

impl<'a, P> Ready<'a, P> {
    pub fn get_mut(&mut self) -> &mut P {
        let Pending::Value(_, value) = self.0 else {
            unreachable!("pending")
        };
        value
    }

    pub fn take(self) -> (P, &'a mut Pending<P>) {
        let Pending::Value(_, value) = mem::take(self.0) else {
            unreachable!("pending")
        };
        (value, self.0)
    }

    pub fn block(self) {
        self.0.block();
    }

    pub fn clear(self) {
        *self.0 = Pending::Idle;
    }

    pub fn input(self) {
        *self.0 = Pending::InputBlocked;
    }
}
