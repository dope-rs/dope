use std::{marker, num};

use crate::io::reactor::{complete, event::kind::Native};
use frame::Decode as _;
use o3::base::num::bounded;

mod close;
mod codec;
mod context;
mod decoded;
pub mod frame;
pub mod host;
mod tuning;

pub use close::Close;
pub use codec::Codec;
pub use context::Context;
pub use decoded::Decoded;
pub use tuning::Tuning;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Encoded<C>(u64, marker::PhantomData<fn() -> C>);

const SHIFT: u32 = 56;
const SLOT: u64 = (1 << 24) - 1;
const TUNING: u8 = 13;
const PREP: u8 = 16;
const OPEN: u64 = 245 << SHIFT;
const OWNED_FD: u64 = 246 << SHIFT;
const ACCEPT: u64 = 247 << SHIFT;
const MIN: u8 = 251;
const MAX: u8 = 254;
const PROOF: u64 = 3_u64 << SHIFT;
const PAYLOAD: u64 = (1_u64 << SHIFT) - 1;

impl<C: host::Context> complete::Token for Encoded<C> {
    fn encode(self) -> u64 {
        self.0
    }

    fn decode(raw: u64) -> Self {
        Self(raw, marker::PhantomData)
    }
}

impl<C: host::Context> Encoded<C> {
    pub fn issued(key: C::Key, kind: Native) -> Self {
        let tag = match kind {
            Native::Open => OPEN,
            Native::AcceptFd => OWNED_FD,
            Native::Accept => ACCEPT,
            _ => 0,
        };
        Self(tag | key.into(), marker::PhantomData)
    }

    pub fn producer(self) -> Option<Native> {
        match self.0 & !PAYLOAD {
            OPEN => Some(Native::Open),
            OWNED_FD => Some(Native::AcceptFd),
            ACCEPT => Some(Native::Accept),
            _ => None,
        }
    }
}

impl<C: host::Context> Codec for Encoded<C> {
    type Context = C;
    type Close<'d> = Closing<'d, C>;
    type Tuning = Tune<C::Slot>;
    type Frame = Frame<C>;

    fn close(control: Self::Close<'_>) -> Self {
        Self(control.raw(), marker::PhantomData)
    }

    fn flight(key: C::Key) -> Self {
        Self(key.into(), marker::PhantomData)
    }

    fn prepare() -> Self {
        let raw: num::NonZero<u64> = C::control(PREP, C::ZERO).into();
        Self(raw.get(), marker::PhantomData)
    }

    fn shutdown() -> Self {
        let raw: num::NonZero<u64> = C::SHUTDOWN.into();
        Self(raw.get(), marker::PhantomData)
    }

    fn tuning(control: Self::Tuning) -> Self {
        let raw: num::NonZero<u64> = C::control(TUNING, control.slot()).into();
        Self(raw.get(), marker::PhantomData)
    }

    fn cancel_key(key: C::Key) -> Self {
        Self((250_u64 << SHIFT) | key.into(), marker::PhantomData)
    }

    fn cancel_tune(control: Self::Tuning) -> Self {
        let slot: num::NonZero<u32> = control.slot().into();
        Self(
            (249_u64 << SHIFT) | u64::from(slot.get() - 1),
            marker::PhantomData,
        )
    }

    fn closed(self) -> Option<C::Returned> {
        Closing::<C>::decode(self.0)
    }

    fn cancel(cancel: host::Cancel<C::Key, Self::Tuning>) -> Self {
        use host::Cancel;
        match cancel {
            Cancel::Flight(key) => Self::cancel_key(key),
            Cancel::Tuning(tuning) => Self::cancel_tune(tuning),
        }
    }

    fn decode(self) -> Decoded<C::Key, C::Returned, Self::Frame, Self::Tuning> {
        if let Some(returned) = self.closed() {
            return Decoded::Close(returned);
        }
        let raw = match Frame::from_raw(self.0) {
            Ok(control) => return Decoded::Framework(control),
            Err(raw) => raw,
        };
        if let Some(key) = C::read_key(raw) {
            return Decoded::Flight(key);
        }
        let payload = raw & PAYLOAD;
        if self.producer().is_some()
            && let Some(key) = C::read_key(payload)
        {
            return Decoded::Flight(key);
        }
        if raw >> SHIFT == 250 {
            return match C::read_key(payload) {
                Some(key) => Decoded::CancelFlight(key),
                None => Decoded::Invalid,
            };
        }
        if raw >> SHIFT == 249 {
            if payload > SLOT {
                return Decoded::Invalid;
            }
            return Decoded::CancelTuning(Tune::new(C::Slot::from(bounded::raw::U32::clamp(
                payload as usize,
            ))));
        }
        Decoded::Invalid
    }
}

const _: () = assert!(std::mem::size_of::<Encoded<()>>() == std::mem::size_of::<u64>());

type Invariant<'d, C> = marker::PhantomData<fn(&'d (), C) -> (&'d (), C)>;

#[derive(Debug)]
#[repr(transparent)]
pub struct Closing<'d, C>(u64, Invariant<'d, C>);

impl<'d, C: host::Context> Close<'d> for Closing<'d, C> {
    type Context = C;

    fn new(close: &C::Close<'d>) -> Self {
        Self(*close.as_ref(), marker::PhantomData)
    }

    fn retire(retire: &C::Retire<'d>) -> Self {
        use host::Retire as _;
        Self(retire.echo(), marker::PhantomData)
    }

    fn decode(raw: u64) -> Option<C::Returned> {
        unpack(raw).map(C::Returned::from)
    }

    fn raw(self) -> u64 {
        pack(self.0)
    }
}

const fn pack(raw: u64) -> u64 {
    let proof = ((raw & PROOF) >> SHIFT) as u8;
    (((MAX - proof) as u64) << SHIFT) | (raw & PAYLOAD)
}

const fn unpack(raw: u64) -> Option<u64> {
    let tag = (raw >> SHIFT) as u8;
    if tag < MIN || tag > MAX {
        return None;
    }
    let payload = raw & PAYLOAD;
    let proof = ((MAX - tag) as u64) << SHIFT;
    Some(payload | proof)
}

const _: () = {
    assert!(MAX < u8::MAX);
    assert!(MAX - MIN == (PROOF >> SHIFT) as u8);
    assert!(pack(0) == (MAX as u64) << SHIFT);
    assert!(pack(PROOF) == (MIN as u64) << SHIFT);
    assert!(unpack(((MIN as u64) << SHIFT) | PAYLOAD).is_some());
    assert!(unpack(((MAX as u64) << SHIFT) | PAYLOAD).is_some());
    assert!(unpack(PAYLOAD).is_none());
    assert!(unpack((u8::MAX as u64) << SHIFT).is_none());
    assert!(unpack(250_u64 << SHIFT).is_none());
    assert!(unpack(249_u64 << SHIFT).is_none());
    assert!(unpack(248_u64 << SHIFT).is_none());
    assert!(std::mem::size_of::<Closing<'static, ()>>() == std::mem::size_of::<u64>());
};

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Frame<C: Context>(C::Control);

impl<C: Context> frame::Decode for Frame<C> {
    type Context = C;
    type Tuning = Tune<C::Slot>;

    fn from_raw(raw: u64) -> Result<Self, u64> {
        Ok(Self(C::Control::try_from(raw)?))
    }

    fn decode(self) -> frame::Control<Self::Tuning> {
        if self.0 == C::SHUTDOWN {
            return frame::Control::Shutdown;
        }
        let raw: num::NonZero<u64> = self.0.into();
        let slot = C::Slot::from(bounded::raw::U32::clamp((raw.get() & SLOT) as usize));
        if self.0 == C::control(TUNING, slot) {
            return frame::Control::Tuning(Tune::new(slot));
        }
        if self.0 == C::control(PREP, C::ZERO) {
            return frame::Control::ClosePrep;
        }
        frame::Control::Unknown
    }

    fn control(self) -> C::Control {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Tune<S>(S);

impl<S: Copy + Eq> Tuning for Tune<S> {
    type Slot = S;

    fn new(slot: S) -> Self {
        Self(slot)
    }

    fn slot(self) -> S {
        self.0
    }
}
