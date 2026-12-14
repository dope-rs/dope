use std::{cell::Cell, marker::PhantomData, os::fd::BorrowedFd, task::Poll};

use o3::{
    base::marker::ThreadBound,
    buffer::{bytes::bounded::Value, write},
    depot::{self, index::Initialized},
    mem::slot,
};

use crate::{
    engine::register,
    io::{
        file::{self, native},
        reactor::{Full, complete, submit::Slot},
        socket::{self, accept, addr, msg, option},
    },
};

mod context;
mod guard;

pub use context::Context;
pub use guard::Guard;

type Brand<T> = PhantomData<(ThreadBound, fn(*mut T))>;

pub trait Host {
    type Grant<V, K, A>: Into<(V, K, A)>;
}

/// # Safety
/// Retain the returned buffer context alongside the backend until native
/// quiescence and destruction, including every returned partial cleanup owner.
#[repr(transparent)]
pub struct Boot<R>(R);

impl<R> Boot<R> {
    pub fn new(owner: R) -> Self {
        Self(owner)
    }
}

#[derive(Clone, Copy)]
pub struct Authority<H>(Brand<H>);

impl<H: Host> Authority<H> {
    pub fn install<R>(boot: depot::raw::Proof<(Boot<R>, H), Initialized<Self>>) -> (R, Self) {
        let (Boot(owner), _) = boot.into_inner();
        (owner, Self(PhantomData))
    }

    pub fn issue<V, K, A>(&self, grant: H::Grant<V, K, A>) -> Issued<V, K, A> {
        Issued(grant.into(), PhantomData)
    }
}

#[repr(transparent)]
pub struct Issued<V, K, A>((V, K, A), Brand<(V, K, A)>);

impl<V, K, A> Issued<V, K, A> {
    pub fn into_parts(self) -> (V, K, A) {
        self.0
    }
}

impl<V, K, A> AsRef<A> for Issued<V, K, A> {
    fn as_ref(&self) -> &A {
        &self.0.2
    }
}

type Options<C> = <<C as Context>::Native as file::File>::Options;
type Metadata<'a, C> = slot::Vacant<'a, <<C as Context>::Native as file::File>::Metadata>;
type Watch<C> = <<C as Context>::Native as native::Dir>::Watch;
type Permit<C> = <<C as Context>::Native as accept::Batch>::Permit;
type Socket<'a, C> = (Permit<C>, BorrowedFd<'a>);
type Input<'a> = Value<&'a [u8]>;
type Output<'a> = Value<&'a mut write::Output>;
type Values<'a, const N: usize> = &'a [Cell<std::ffi::c_int>; N];
type Entry<V, C, A> = Issued<V, <C as Context>::Key, A>;

/// Submits into an admitted native slot. All borrowed inputs and exclusive outputs
/// remain owned by the host through terminal completion or quiescence.
pub trait Retain<C: Context>: Sized {
    fn send(issued: Entry<Self, C, (Slot, Input<'_>)>);
    fn send_fd(issued: Entry<Self, C, (Permit<C>, BorrowedFd<'_>, Input<'_>)>);
    fn send_msg(issued: Entry<Self, C, (Slot, msg::Message<'_>)>);
    fn send_msg_fd(issued: Entry<Self, C, (Permit<C>, BorrowedFd<'_>, msg::Message<'_>)>);
    fn accept(issued: Entry<Self, C, (Slot, &mut addr::Storage)>);
    fn poll_fd(issued: Entry<Self, C, Socket<'_, C>>);
    fn recv_fd(issued: Entry<Self, C, Socket<'_, C>>);
    fn shutdown_fd(issued: Entry<Self, C, Socket<'_, C>>);
    fn open(issued: Entry<Self, C, (BorrowedFd<'_>, &std::ffi::CStr, &Options<C>)>);
    fn read_at(issued: Entry<Self, C, (BorrowedFd<'_>, Output<'_>, file::Offset)>);
    fn write_at(issued: Entry<Self, C, (BorrowedFd<'_>, Input<'_>, file::Offset)>);
    fn metadata(issued: Entry<Self, C, (BorrowedFd<'_>, Metadata<'_, C>)>);
    fn sync(issued: Entry<Self, C, (BorrowedFd<'_>, file::Sync)>);
    fn rename(issued: Entry<Self, C, (BorrowedFd<'_>, &std::ffi::CStr, &std::ffi::CStr)>);
    fn unlink(issued: Entry<Self, C, (BorrowedFd<'_>, &std::ffi::CStr)>);
    fn watch(issued: Entry<Self, C, (&Watch<C>, Output<'_>)>);
}

pub trait Service<T: complete::Token>: Sized {
    type Reject;

    fn cancel<const ALL: bool>(self, target: T, complete: T) -> Result<(), Self::Reject>;
    fn arm(issued: Issued<Self, T, register::Source<'_>>) -> Result<(), crate::Errno>;
    fn defer(issued: Issued<Self, T, socket::Deferred<Slot>>);
}

pub trait Chain<T: complete::Token, const N: usize>: Sized {
    fn submit(issued: Issued<Self, T, (Values<'_, N>, impl option::Cursor, Slot)>);
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cancelled {
    Submitted,
    Completed,
}

/// The native queue does not own the requested completion.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Absent;

/// Native preparation failed without changing the requested operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cause<F> {
    Absent(Absent),
    Reactor(F),
}

/// Queue exhaustion and rejected native state have distinct recovery paths.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error<E> {
    Full(Full),
    Rejected(E),
}

impl<E> From<Full> for Error<E> {
    fn from(full: Full) -> Self {
        Self::Full(full)
    }
}

impl<E> Error<E> {
    pub fn pending<T>(self) -> Result<Poll<T>, E> {
        match self {
            Self::Full(_) => Ok(Poll::Pending),
            Self::Rejected(error) => Err(error),
        }
    }

    pub fn with_target<K>(self, key: K) -> Error<(K, E)> {
        match self {
            Self::Full(full) => Error::Full(full),
            Self::Rejected(error) => Error::Rejected((key, error)),
        }
    }

    pub fn retry(self, retry: &mut bool) -> Self {
        if matches!(self, Self::Full(_)) {
            *retry = true;
        }
        self
    }
}
