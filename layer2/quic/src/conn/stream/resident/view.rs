use std::mem;

use crate::conn;
use crate::conn::stream::resident::{Foreign, Handle, Key, Local, Origin, Owner};
use crate::runtime::brand;
use crate::stream;
use crate::wire::stream::Id;

/// Immutable resident registry access branded to one connection scope.
#[repr(transparent)]
pub struct View<'access, 'conn, 'd, const DOMAIN: u8, B: stream::Recv> {
    connection: &'access conn::Machine<'d, DOMAIN, B>,
    brand: brand::Token<'conn>,
}

impl<'conn, 'd, const DOMAIN: u8, B: stream::Recv>
    View<'_, 'conn, 'd, DOMAIN, B>
{
    pub(in crate::conn) fn new<'access>(
        state: &'access conn::Machine<'d, DOMAIN, B>,
        brand: brand::Token<'conn>,
    ) -> View<'access, 'conn, 'd, DOMAIN, B> {
        View {
            connection: state,
            brand,
        }
    }

    /// Stable identity retained once by an upper protocol spanning lexical scopes.
    pub fn origin(&self) -> Origin {
        self.connection.streams.state.receive.map.meta().origin()
    }

    /// Resolves one wire identity into its resident generational key.
    pub fn key(&self, id: Id) -> Option<Key> {
        self.connection.streams.state.resident.key(id)
    }

    /// Resolves one wire identity into branded resident auth.
    pub fn handle(&self, id: Id) -> Option<Handle<'conn>> {
        let key = self.key(id)?;
        Some(Handle::new(Local::new(id, key)))
    }

    /// Resolves a generation-checked resident key into branded auth without hashing.
    pub fn handle_key(&self, key: Key) -> Option<Handle<'conn>> {
        let id = self.id(key)?;
        Some(Handle::new(Local::new(id, key)))
    }

    /// Resolves a generation-checked resident key without hashing.
    pub fn id(&self, key: Key) -> Option<Id> {
        self.connection.streams.state.resident.id(key)
    }

    /// Validates one retained connection origin for this lexical access.
    pub fn owner(&self, origin: Origin) -> Result<Owner<'conn>, Foreign> {
        if origin != self.origin() {
            return Err(Foreign::new(self.origin(), origin));
        }
        Ok(Owner::new(self.brand))
    }

    /// Recovers branded auth by direct generation lookup without hashing.
    pub fn bind(&self, owner: Owner<'conn>, local: Local) -> Result<Handle<'conn>, super::Stale> {
        self.connection.streams.state.resident.try_id(local)?;
        Ok(owner.handle(local))
    }
}

const _: () = {
    assert!(
        mem::size_of::<View<'_, '_, '_, 0, Vec<u8>>>()
            == mem::size_of::<&conn::Machine<'_, 0, Vec<u8>>>()
    );
};
