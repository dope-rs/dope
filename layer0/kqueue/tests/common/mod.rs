pub mod cancel;
mod failure;
pub mod reactor;
mod record;
pub mod signal;
pub mod slots;
pub mod socket;

use std::{cell::Cell, ops::ControlFlow};

use dope_core::{
    driver::{
        life::native::Context,
        route::{SLOT_BITS, indices::SlotIndex, table::Capacity},
    },
    io::fd::handles::{Accepted, PhysicalSlot},
};
use dope_kqueue::{
    Backend,
    reactor::{ready::store::Create, watch},
    ring::{Ring, Slot},
    store::table,
};
use dope_sys::{
    engine::{
        self, Install as _, Local, Port as _, Queue as _, Rejected,
        admit::{self, Chain, Guard, Retain},
        ring::config::Build,
    },
    io::{
        reactor::{
            complete::{Dequeued, Parts, flags::Flow},
            ready::Fault,
            submit::Target as _,
        },
        socket::option::{self, Kind},
    },
    memory::{
        Receive,
        buffer::{Canary, Release},
    },
    ring::cqe::{flags::Flags, outcome::Outcome},
    table::{
        Install,
        token::{Codec as _, Encoded, host::Context as _},
    },
};
pub use failure::Failure;
use o3::{
    base::num::bounded,
    buffer::bytes::bounded::Value,
    depot::{self, capacity::Limit},
};
pub use record::Record;

use crate::common::slots::Slots;

type Poll = watch::Poll<Slots, Failure>;
type Files = table::Files<Slots>;
type Token = Encoded<Context>;
type Pool = <Backend as engine::raw::Native>::Pool<Receive>;
const FILES: u32 = 3;

#[derive(Debug)]
pub enum ReceiveError {
    Empty,
    Missing(Parts<Token, Outcome, Flags>),
}

#[derive(Debug)]
pub enum ArmError {
    Create(Create),
    Socket(socket::Error),
    Install(Install<u32>),
    Key,
    Admission(admit::Error<Fault>),
    Slot((SlotIndex, Capacity)),
}

struct Host;

impl admit::Host for Host {
    type Grant<V, K, A> = (V, K, A);
}

pub struct Native {
    pub ring: Ring<Token, Receive>,
    _pool: Pool,
    issuer: admit::Authority<Host>,
}

impl Native {
    pub fn try_reading() -> Result<(Self, socket::Peer, Token, Token), ArmError> {
        let mut owner = Self::try_new::<1>().map_err(ArmError::Create)?;
        let (socket, peer) = socket::try_pair().map_err(ArmError::Socket)?;
        owner
            .ring
            .install(Slot::ZERO, socket)
            .map_err(ArmError::Install)?;
        let key = Context::read_key(1 << SLOT_BITS).ok_or(ArmError::Key)?;
        let target = Token::flight(key);
        Guard::<Context>::recv(
            owner.ring.try_one().map_err(ArmError::Admission)?,
            Self::physical::<0>().map_err(ArmError::Slot)?,
            target,
        );
        Ok((owner, peer, target, Token::cancel_key(key)))
    }

    pub fn receive(&mut self, token: Token) -> Result<Option<Dequeued<Local>>, ReceiveError> {
        let receipt = self.ring.pop().ok_or(ReceiveError::Empty)?;
        let parts = receipt.raw.into_parts();
        let bid = parts
            .flags
            .meta()
            .buffer()
            .ok_or(ReceiveError::Missing(parts))?;
        assert_eq!(
            parts,
            Parts::new(
                token,
                Outcome::new(1),
                Flags::receive(Flow::More, Some(bid))
            )
        );
        Release::release(self.issuer.issue((&mut self.ring, (), bid)));
        Ok(receipt.local)
    }

    pub fn send_blocked(&mut self, target: Token) -> Result<(), admit::Error<Fault>> {
        let vacancy = self.ring.try_one()?;
        let input = Value::prefix(&[43; 4096]);
        Retain::<Context>::send(self.issuer.issue((vacancy, target, (Slot::ZERO, input))));
        Ok(())
    }

    pub fn submit<'a>(
        &'a mut self,
        values: &'a [Cell<libc::c_int>; 3],
        options: &mut Options,
        first: Token,
    ) -> Result<&'a mut Ring<Token, Receive>, admit::Error<Fault>> {
        let chain = self.ring.try_reserve(Limit::<3>::fixed::<3>())?;
        Chain::submit(
            self.issuer
                .issue((chain, first, (values, options, Slot::ZERO))),
        );
        Ok(&mut self.ring)
    }

    pub fn physical<const INDEX: u16>() -> Result<PhysicalSlot, (SlotIndex, Capacity)> {
        let capacity = Capacity::from(bounded::raw::NonZeroU32::exact::<FILES>());
        Accepted::try_from((SlotIndex::from(INDEX), capacity)).map(PhysicalSlot::from)
    }

    pub fn try_new<const N: usize>() -> Result<Self, Create> {
        let count = Limit::<N>::fixed::<N>().count();
        let config = Build {
            submit: count,
            complete: count,
            defer: false,
            files: bounded::raw::U32::exact::<FILES>(),
            range: Some(bounded::raw::U32::exact::<2>()),
            receivers: 2,
            receive: <Receive as Canary>::LAYOUT,
        };
        let mut recovery = engine::raw::Recovery::default();
        let (ring, pool, _) = unsafe {
            <Backend as engine::raw::Native>::try_new::<Token, _, ()>(config, &mut recovery)
        }
        .map_err(|error| match error {
            Rejected::Refused(cause) => cause,
            Rejected::Removed((never, _)) => match never {},
            Rejected::Cleanup(state) | Rejected::Release(state) => match *state {},
        })?;
        let boot = unsafe { depot::raw::Proof::initialized(admit::Boot((ring, pool), Host)) };
        let ((ring, pool), issuer) = admit::Authority::install(boot);
        Ok(Self {
            ring,
            _pool: pool,
            issuer,
        })
    }
}

#[derive(Clone, Copy)]
pub struct Options {
    pub taken: usize,
    pub value: option::Value,
}

impl option::Cursor for &mut Options {
    type Step = Options;

    fn pop(&mut self) -> Options {
        self.taken += 1;
        **self
    }
}

impl option::Step for Options {
    fn kind(&self) -> ControlFlow<Kind, Kind> {
        match self.taken {
            1 => ControlFlow::Continue(Kind::RECV_BUFFER),
            2 => ControlFlow::Continue(Kind::KEEP_ALIVE_IDLE),
            _ => ControlFlow::Break(Kind::KEEP_ALIVE_INTERVAL),
        }
    }

    fn value(&self) -> &option::Value {
        &self.value
    }
}
