use dope_sys::{
    io::Close,
    memory::{
        self,
        buffer::{Receive, provided},
    },
};
use o3::{buffer::storage::provided::native, depot};

use crate::reactor::{
    buffers::cleanup::{Cleanup, Create},
    mappings,
};

#[derive(Debug)]
pub struct Context<L: Receive>(pub(crate) native::raw::Offered<L>);

impl<L: Receive> provided::Context for Context<L> {
    type Error = Create;
    type Cleanup = Cleanup;

    fn new(layout: L) -> Result<Self, Self::Error> {
        let bytes = usize::from(layout.entries().get()) * layout.capacity().get() as usize;
        let buffers = mappings::Buffer::<u8>::allocate(bytes)?;
        let region = (buffers.base(), buffers.bytes(), layout);
        Ok(Self(native::raw::Offered::new(unsafe {
            depot::raw::Proof::initialized(region)
        })))
    }
}

impl<L: Receive> Context<L> {
    pub(in crate::reactor) fn into_region(self) -> mappings::Region {
        mappings::Region::mapped(self.0.into_mapped())
    }
}

impl<L: Receive> memory::Context for Context<L> {
    type Layout = L;

    fn layout(&self) -> L {
        *self.0.mapping().geometry()
    }
}

impl<L: Receive> Close for Context<L> {
    type State = <mappings::Region as Close>::State;

    fn try_close(self) -> Result<(), Self::State> {
        self.into_region().try_close()
    }
}
