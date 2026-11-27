use std::{marker, mem};

use dope_core::io::transfer;
use dope_net::link::egress::{Resident, data};

/// Admitted nonempty payload length for output planning.
/// The caller retains the source; final admission validates the transferred owner.
pub struct Body<B> {
    pub(super) len: transfer::NonZero,
    owner: marker::PhantomData<fn(B) -> B>,
}

impl<B> Body<B> {
    pub fn try_new<'d>(owner: &B) -> Result<Self, dope_net::link::egress::load::Error>
    where
        B: data::raw::Payload<'d>,
    {
        let len = transfer::Len::try_new(owner.len()).map_err(dope_net::link::egress::load::Error::Transfer)?;
        let len = transfer::NonZero::try_from(len).map_err(dope_net::link::egress::load::Error::Empty)?;
        Resident::try_from(owner.resident_bytes()).map_err(dope_net::link::egress::load::Error::Resident)?;
        Ok(Self {
            len,
            owner: marker::PhantomData,
        })
    }
}

const _: () = {
    assert!(mem::size_of::<Body<()>>() == mem::size_of::<u32>());
    assert!(mem::size_of::<Option<Body<()>>>() == mem::size_of::<Body<()>>());
};
