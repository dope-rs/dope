use crate::process::{control, failure::bus};
use dope_core::{
    Errno,
    dope_sys::{
        engine::Inputs,
        thread::{self, affinity},
    },
};
use o3::{alloc, mem};
use std::{num::NonZeroU32, ops::ControlFlow};
pub(in crate::process) mod buses;
mod group;
pub use group::Group;

use o3::base::time::Positive;

/// Main-process notification performed after every required worker is ready.
pub trait Notify {
    type Error;
    type Heartbeat: Heartbeat<Self::Error>;

    fn ready(self) -> Result<Self::Heartbeat, Self::Error>;
}

/// Explicit steady-state watch owned by the process manager.
pub trait Heartbeat<E> {
    fn period(&self) -> Positive;
    fn pulse(&self) -> Result<(), E>;

    fn draining(&self) -> Result<(), E>;
}

pub enum Failure<X> {
    Affinity(affinity::Error),
    Entry(X),
}

type Message<C> = (C, Result<bus::Event, bus::Read>);
type Active<C> = ControlFlow<Result<(), Errno>, Message<C>>;
type Joined<C, X> = (C, Option<bus::Read>, control::Outcome<(), Failure<X>>);

pub trait Poll<T> {
    fn workers(&self) -> NonZeroU32;
    fn poll(&mut self, timeout: i32) -> Result<Option<T>, Errno>;
}

pub trait Endpoint {
    fn request(&mut self) -> Result<(), Errno>;
    fn recv(&mut self) -> Result<bus::Event, bus::Read>;
    fn close(self, failure: Option<bus::Read>);
}

/// The started prefix retains all its endpoints and outputs through joining.
pub trait Cohort<'id> {
    type Main;
    type State;
    type Cpu: Copy;
    type Error;
    type Clock: Inputs;
    const GATED: bool;
    fn clock(&self) -> Self::Clock;
    fn capacity(&self) -> usize;
    fn start(&mut self) -> Result<(), (Self::Cpu, thread::Error)>;
    fn active<'a>(
        &'a mut self,
        live: mem::raw::Members<'a, 'id>,
    ) -> Result<impl Poll<Active<Self::Cpu>>, alloc::Error>;
    fn draining<'a>(
        &'a mut self,
        live: mem::raw::Members<'a, 'id>,
    ) -> Result<impl Poll<Message<Self::Cpu>>, alloc::Error>;
    fn ports<'p>(
        &'p mut self,
    ) -> impl Iterator<
        Item = (
            &'p mut mem::raw::Member<'id, Self::Main>,
            &'p mut Self::State,
        ),
    >
    where
        'id: 'p;
    fn port<'a>(main: &'a Self::Main, state: &'a mut Self::State) -> impl Endpoint;
    fn join(self) -> impl Iterator<Item = Joined<Self::Cpu, Self::Error>>;
}
