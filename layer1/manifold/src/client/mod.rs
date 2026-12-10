pub mod app;
pub mod attempt;
pub mod session;
pub mod side;

pub mod close;
pub mod conn;
pub mod deadline;
pub mod port;

use crate::network::conn::egress::{
    self, credit,
    metadata::{Queue, pool::Pool},
    reserve::demand,
};
use dope_core::driver::{
    route::{Identity, KeyTag},
    schedule::ready,
};
use dope_net::link::egress::{data, lane::Lane};

use o3::{base::num::bounded, depot::arena::slab::key, mem::Rejected};

type AttemptKey<'d, ID> =
    key::Handle<attempt::Tag<'d, ID>, { u32::MAX }, bounded::raw::U32<0, { u32::MAX - 1 }>>;
type AttemptError<'d, ID> = Rejected<AttemptKey<'d, ID>, key::Observation>;

pub struct Destination<'a, 'd, B: data::raw::Payload<'d>, ID: Identity = KeyTag<0>> {
    id: conn::Id<'d, ID>,
    pub ready: ready::Target<'d>,
    pool: &'a Pool<'d, B, (), credit::Ready<'d>, demand::Fallible, B::Position>,
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity> Copy for Destination<'_, 'd, B, ID> {}
impl<'d, B: data::raw::Payload<'d>, ID: Identity> Clone for Destination<'_, 'd, B, ID> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a, 'd, B: data::raw::Payload<'d>, ID: Identity> Destination<'a, 'd, B, ID> {
    pub const fn id(&self) -> conn::Id<'d, ID> {
        self.id
    }

    pub fn queue(&self) -> Queue<'a, 'd, B> {
        Queue {
            pool: self.pool,
            lane: Lane::from_slot(self.id.key().lane()),
        }
    }
}

pub const IOV_CAP: usize = egress::IOV_CAP;
