use crate::{
    conn::stream::{
        Error, Streams, id, resident,
        state::{self, receive::credits},
    },
    stream::Recv,
    wire::stream::{Direction, Id},
};
use o3::base::cell::region::Identity;

pub struct Registry<'a, 'conn, 'd, B: Recv, Z = ()> {
    pub(super) streams: &'a Streams<'d, B>,
    pub(super) brand: Identity<'conn, 0, Z>,
}

impl<'conn, B: Recv, Z> Registry<'_, 'conn, '_, B, Z> {
    pub fn resolve_send(&self, id: Id) -> Result<id::Identity<'conn, 0, Z>, Error> {
        state::Access::Send.check(id, self.streams.local())?;
        Ok(id::Identity::new(self.brand, id))
    }

    pub fn resolve_recv(&self, id: Id) -> Result<id::Identity<'conn, 1, Z>, Error> {
        state::Access::Receive.check(id, self.streams.local())?;
        Ok(id::Identity::new(self.brand, id))
    }

    pub fn resolve_bidi(&self, id: Id) -> Result<id::Identity<'conn, 2, Z>, Error> {
        if matches!(id.direction(), Direction::Uni) {
            return Err(Error::InvalidDirection);
        }
        Ok(id::Identity::new(self.brand, id))
    }

    pub fn try_recv_eof(
        &self,
        handle: resident::Handle<'conn, Z>,
    ) -> Result<bool, resident::Stale> {
        let local = handle.local();
        let streams = self.streams;
        Ok(streams
            .resident
            .try_slot::<false>(local)?
            .and_then(|slot| streams.receive.map.current(slot))
            .is_some_and(|resolved| resolved.state().is_eof())
            || streams.is_recv_done(local.id()))
    }

    pub fn origin(&self) -> resident::Origin {
        self.streams.state.receive.map.meta().origin()
    }

    pub fn resident_key(&self, id: Id) -> Option<resident::Key> {
        self.streams.state.resident.key(id)
    }

    pub fn handle(&self, id: Id) -> Option<resident::Handle<'conn, Z>> {
        let key = self.resident_key(id)?;
        Some(resident::Handle::new(
            resident::Local::new(id, key),
            self.brand,
        ))
    }

    pub fn handle_key(&self, key: resident::Key) -> Option<resident::Handle<'conn, Z>> {
        let id = self.streams.state.resident.id(key)?;
        Some(resident::Handle::new(
            resident::Local::new(id, key),
            self.brand,
        ))
    }

    pub fn is_recv_eof(&self, stream: id::Identity<'conn, 1, Z>) -> bool {
        self.streams.has_recv_fin::<true>(stream.id())
    }

    pub(in crate::conn) fn is_origin<T>(&self, proof: &credits::Receipt<T>) -> bool {
        proof.belongs_to(self.streams.state.receive.map.meta())
    }
}
