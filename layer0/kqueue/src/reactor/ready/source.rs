use crate::reactor::ready::store::Layout;

pub trait Source<C: Layout> {
    const LAYOUT: ();
}
