pub mod accept;
pub mod arm;
pub mod flight;

use std::mem;

use dope_sys::{
    engine::admit,
    io::{reactor::event::kind::Send, request::Source, socket::msg},
    table::token::Codec,
};
use flight::{GENERATION_BITS, INDEX_BITS, Target};
use o3::{depot::arena::flight::Issuer, mem::slot};

use crate::{
    Backend, Token, Vacancy,
    driver::{self, life::native::Context, result, route},
    io::fd::handles,
};

type Path = ((), ((),));
type Permit<'q, 'd> = Issuer<'q, 'd, Path, Target, INDEX_BITS, GENERATION_BITS>;

type Authority = admit::Authority<crate::ring::Host>;

pub(crate) struct Granted<V, K, A>(V, K, A);

impl<V, K, A> Granted<V, K, A> {
    pub(crate) fn into_parts(self) -> (V, K, A) {
        (self.0, self.1, self.2)
    }

    fn issue(self, host: &Authority) -> admit::Issued<V, K, A> {
        host.issue(crate::ring::Grant::retained(self))
    }
}

/// Native capacity retained while its owner initializes the final message slot.
pub struct Admission<'a, 'd> {
    native: Vacancy<'a>,
    authority: Authority,
    issuer: Permit<'a, 'd>,
}

impl<'a, 'd> Admission<'a, 'd> {
    pub fn try_new(context: &'a mut driver::Local<'d>) -> Result<Self, result::SubmitError> {
        const {
            assert!(mem::size_of::<Self>() == mem::size_of::<Vacancy<'a>>());
            assert!(mem::align_of::<Self>() == mem::align_of::<Vacancy<'a>>());
        }
        let (native, flights) = driver::Sender::from(context).try_admit()?;
        Ok(Self {
            native,
            issuer: flights.port.issue(),
            authority: flights.authority,
        })
    }

    pub fn send_msg<'s, Tag: route::Tag, B: 'd, J>(
        self,
        fd: &handles::Datagram<'d>,
        place: flight::raw::Place<'s, 'd, Tag, B, J>,
        target: route::Operation<'d, Tag, Send>,
        filled: slot::Occupied<'s, B, J>,
        build: impl for<'r> FnOnce(&'r mut B) -> msg::Message<'r>,
    ) {
        let mut staged = place.send(target, filled, &self.issuer);
        let key = flight::Echo::from_inner(staged.wire());
        let message = build(staged.backing());
        let slot = <Backend as Source<Context>>::target(fd.slot());
        let grant = Granted(self.native, Token::flight(key), (slot, message));
        admit::Retain::<Context>::send_msg(grant.issue(&self.authority));
        staged.commit();
    }
}
