use std::mem;

#[must_use]
#[repr(transparent)]
pub(in crate::storage::queries) struct Lease(crate::ServerIndex);

impl Lease {
    pub(in crate::storage::queries::stream) const fn acquired(server: crate::ServerIndex) -> Self {
        Self(server)
    }

    pub(in crate::storage::queries) const fn server(&self) -> crate::ServerIndex {
        self.0
    }
}

const _: () = assert!(mem::size_of::<Lease>() == 1);
const _: () = assert!(mem::size_of::<Option<Lease>>() == 1);
const _: () = assert!(!mem::needs_drop::<Lease>());
