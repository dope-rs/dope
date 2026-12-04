use dope_sys::io::request::{Context, Source};

use crate::{Backend, reactor::sq};

impl<C: Context> Source<C> for Backend {
    type Target = sq::Fixed;

    fn target(slot: C::Target) -> sq::Fixed {
        sq::Fixed::new(slot.into())
    }
}
