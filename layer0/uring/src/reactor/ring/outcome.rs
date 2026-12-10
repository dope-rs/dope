use std::mem;

use dope_sys::{
    io::reactor::complete::{self, Decode, flags},
    probe::{Check, Failure},
};

use crate::{
    Observed,
    reactor::cq::{flags::Meta, outcome},
};
use o3::base::num::bounded;

type Value = bounded::raw::U32<0, { i32::MAX as u32 }>;

pub struct Outcome<T, P> {
    token: T,
    outcome: outcome::Outcome,
    meta: Meta,
    probe: P,
}

impl<T: complete::raw::Token, P: Copy> Outcome<T, P> {
    pub fn new(parts: Observed<T>, probe: P) -> Result<Self, Failure<P, Observed<T>>> {
        let meta = match parts.flags.decode() {
            Ok(meta) => meta,
            Err(invalid) => {
                let observed = Observed::new(parts.token, parts.outcome, invalid.into());
                return Err(Failure::new(probe, Check::InvalidFlags(observed)));
            }
        };
        Ok(Self {
            token: parts.token,
            outcome: parts.outcome,
            meta,
            probe,
        })
    }

    pub fn success(&self) -> Result<Value, Failure<P, Observed<T>>> {
        match self.outcome.decode() {
            Decode::Value(value) => Ok(value),
            Decode::Error(_) => Err(Failure::new(self.probe, Check::Rejected(self.observed()))),
            Decode::Invalid(_) => Err(self.unexpected()),
        }
    }

    pub fn zero(self) -> Result<(), Failure<P, Observed<T>>> {
        let result = self.success()?;
        if result.get() == 0 {
            Ok(())
        } else {
            Err(self.unexpected())
        }
    }

    pub fn canceled(self) -> Result<(), Failure<P, Observed<T>>> {
        if self.outcome == outcome::Outcome::from_error(dope_sys::Errno::CANCELED)
            && matches!(self.meta.flow(), flags::Flow::Last)
        {
            Ok(())
        } else {
            Err(self.unexpected())
        }
    }

    pub fn cancel(self) -> Result<(), Failure<P, Observed<T>>> {
        if self.outcome == outcome::Outcome::from_error(dope_sys::Errno::CANCELED)
            && self.meta.buffer().is_none()
        {
            Ok(())
        } else {
            Err(self.nonterminal())
        }
    }

    pub fn probe(&self) -> P {
        self.probe
    }

    pub fn meta(&self) -> Meta {
        self.meta
    }

    pub fn unexpected(&self) -> Failure<P, Observed<T>> {
        Failure::new(self.probe, Check::Unexpected(self.observed()))
    }

    pub fn nonterminal(&self) -> Failure<P, Observed<T>> {
        Failure::new(self.probe, Check::Nonterminal(self.observed()))
    }

    fn observed(&self) -> Observed<T> {
        Observed::new(self.token, self.outcome, self.meta.into())
    }
}

const _: () = {
    assert!(mem::size_of::<Outcome<u64, u8>>() == 3 * mem::size_of::<u64>());
    assert!(mem::align_of::<Outcome<u64, u8>>() == mem::align_of::<u64>());
};
