use std::{ops, pin};

use dope_core::{
    driver::{
        self,
        route::{self, Identity, table::conn as table},
        schedule,
    },
    io::event::net::recv,
};
use crate::network::wire::domain;

use crate::{
    app::{env, receive::ingress},
    network::listener::{
        self,
        handler::{self, failures, policy, send},
    },
};

/// Receive and failure policies bound to one concrete wire owner.
pub trait Runtime<'w, 'd: 'w, ID: Identity>:
    handler::Application<'d, ID, WireFailure: failures::Policy<'w, 'd, Self, ID>>
{
    type Notification: send::Policy<'d, ID, Self>;

    fn retained(&self, count: table::Capacity) -> Result<domain::Retained, crate::ConfigError>;
    fn resident(&self, count: table::Capacity) -> Result<domain::Resident, crate::ConfigError>;

    fn flush<E>(
        listener: pin::Pin<&mut listener::Listener<'_, 'w, 'd, ID, Self, E>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) where E: env::Spec<Wire = Self::Wire>;

    fn dispatch<E, K: route::Selection>(
        listener: pin::Pin<&mut listener::Listener<'_, 'w, 'd, ID, Self, E>>,
        item: recv::Completion<'d, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> ops::ControlFlow<recv::Completion<'d, K>>
    where
        E: env::Spec<Wire = Self::Wire>;

    fn resume<E>(
        listener: pin::Pin<&mut listener::Listener<'_, 'w, 'd, ID, Self, E>>,
        target: route::Target<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) where
        E: env::Spec<Wire = Self::Wire>;
}

impl<'w, 'd: 'w, ID: Identity, A, N> Runtime<'w, 'd, ID> for A
where
    A: handler::Application<'d, ID>,
    A::WireFailure: failures::Policy<'w, 'd, A, ID>,
    A::Input: policy::Policy<'w, 'd, ID, A, Notification = N>,
    N: send::Policy<'d, ID, A>,
{
    type Notification = N;

    fn retained(&self, count: table::Capacity) -> Result<domain::Retained, crate::ConfigError> {
        <A::Input as policy::Policy<'w, 'd, ID, A>>::retained(self, count)
    }

    fn resident(&self, count: table::Capacity) -> Result<domain::Resident, crate::ConfigError> {
        <A::Input as policy::Policy<'w, 'd, ID, A>>::resident(self, count)
    }

    fn flush<E>(
        listener: pin::Pin<&mut listener::Listener<'_, 'w, 'd, ID, Self, E>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    )
    where E: env::Spec<Wire = Self::Wire>,
    {
        <listener::Listener<'_, 'w, 'd, ID, Self, E> as ingress::Policy<'w, 'd, ID>>::flush(
            listener, turn, driver,
        );
    }

    fn dispatch<E, K: route::Selection>(
        listener: pin::Pin<&mut listener::Listener<'_, 'w, 'd, ID, Self, E>>,
        item: recv::Completion<'d, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> ops::ControlFlow<recv::Completion<'d, K>>
    where
        E: env::Spec<Wire = Self::Wire>,
    {
        <listener::Listener<'_, 'w, 'd, ID, Self, E> as ingress::Policy<'w, 'd, ID>>::dispatch(
            listener, item, turn, driver,
        )
    }

    fn resume<E>(
        listener: pin::Pin<&mut listener::Listener<'_, 'w, 'd, ID, Self, E>>,
        target: route::Target<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) where
        E: env::Spec<Wire = Self::Wire>,
    {
        <listener::Listener<'_, 'w, 'd, ID, Self, E> as ingress::Policy<'w, 'd, ID>>::resume(
            listener, target, turn, driver,
        );
    }
}
