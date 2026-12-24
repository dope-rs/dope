use crate::{
    ask,
    sealed::{gate, id},
};
use dope_manifold::desk;

pub(crate) mod handle;
pub(crate) mod ports;

pub struct Port<'d, U: desk::Pool> {
    pub(crate) desk: gate::Shared<'d, desk::Desk<'d, U>>,
    pub(crate) id: id::Id,
}

impl<'d, U: desk::Pool> Port<'d, U> {
    pub fn new(gate: &gate::Gate<'d>, desk: desk::Desk<'d, U>) -> Self {
        Self {
            desk: gate.bind(desk),
            id: id::Id::next(),
        }
    }

    pub fn handle(&self, at: u32) -> ask::Handle<U> {
        ask::Handle::new(at, self.id)
    }

    pub fn desk<'a>(&'a self, gate: &'a mut gate::Gate<'d>) -> &'a mut desk::Desk<'d, U> {
        gate.edit(&self.desk)
    }
}
