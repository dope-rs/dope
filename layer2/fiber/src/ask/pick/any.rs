use crate::ask;
use dope_manifold::desk;

/// any free connection
pub struct Any;

impl<U: desk::Pool> ask::Pick<U> for Any {
    type Held = ();

    fn hold(_: ask::Handle<U>, _: u32, _: &mut ask::Owner) {}
}
