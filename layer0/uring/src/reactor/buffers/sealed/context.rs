use dope_sys::{
    io::Close,
    memory::{self, Receive},
};
use o3::{buffer::storage::provided::native, depot};

use crate::reactor::{buffers::cleanup::Create, mappings};

#[derive(Debug)]
pub struct Context(pub(crate) native::raw::Offered<Receive>);

impl Context {
    pub fn try_new(layout: Receive) -> Result<Self, Create> {
        let bytes =
            usize::from(layout.slots.nonzero().get()) * layout.width.nonzero().get() as usize;
        let buffers = mappings::Buffer::<u8>::allocate(bytes)?;
        let region = (buffers.base(), buffers.bytes(), layout);
        Ok(Self(native::raw::Offered::new(unsafe {
            depot::raw::Proof::initialized(region)
        })))
    }
    pub(in crate::reactor) fn into_region(self) -> mappings::Region {
        mappings::Region::mapped(self.0.into_mapped())
    }
}

impl memory::Context for Context {
    fn layout(&self) -> Receive {
        *self.0.mapping().geometry()
    }
}

impl Close for Context {
    type State = <mappings::Region as Close>::State;

    fn try_close(self) -> Result<(), Self::State> {
        self.into_region().try_close()
    }
}
