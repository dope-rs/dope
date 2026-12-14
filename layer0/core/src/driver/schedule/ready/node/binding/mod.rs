mod root;

use o3::mem::{self, Return, lease::Open};
pub use root::Root;

use crate::driver::schedule::ready::{
    self,
    node::{
        self,
        topology::{self, local},
    },
};

#[must_use = "a bound child must be reclaimed"]
pub struct Child<'d>(pub(super) ready::NodeKey<'d>);

#[repr(C)]
struct State<'d> {
    parent: node::Parent<'d>,
    child: ready::NodeKey<'d>,
}

impl<'d> State<'d> {
    fn waker(&self) -> node::Parent<'d> {
        self.parent.retarget(self.child.key())
    }
}

impl Return for State<'_> {
    type Item = ();

    fn return_item(self, (): ()) {
        let entries = &self.parent.driver().ready().arena().entries;
        entries.pool.free_node(&entries.slots, self.child);
    }
}

#[must_use = "an admitted node must be bound or released"]
pub struct Admission<'d> {
    held: mem::Lease<Release<'d>, Open>,
}

struct Release<'d>(node::Parent<'d>);

impl<'d> Admission<'d> {
    pub(super) const fn new(parent: node::Parent<'d>, child: ready::ReservedKey<'d>) -> Self {
        Self {
            held: mem::Lease::open(Release(parent), child),
        }
    }

    pub fn try_bind<I: local::Index>(
        self,
        slot: &topology::Slot<'d, I>,
        local: I,
    ) -> Result<Root<'d>, node::Error> {
        let endpoint = slot.try_endpoint(self.held.sink().0)?;
        let (Release(parent), held) = self.held.into_parts();
        let child = bind(parent, held, endpoint, local);
        Ok(Root {
            state: mem::Lease::new(State { parent, child }, ()),
        })
    }
}

impl<'d> Return for Release<'d> {
    type Item = ready::ReservedKey<'d>;

    fn return_item(self, child: Self::Item) {
        let entries = &self.0.driver().ready().arena().entries;
        entries.pool.recycle(&entries.slots, child);
    }
}

/// Exact domain admission whose unused credit returns through its lease.
#[must_use = "an admitted node must be bound or released"]
pub struct Lease<'lease, 'd> {
    held: mem::Lease<Recycle<'lease, 'd>, Open>,
}

struct Recycle<'lease, 'd> {
    parent: node::Parent<'d>,
    chain: &'lease ready::Chain,
}

impl<'lease, 'd> Lease<'lease, 'd> {
    pub(super) fn new(
        parent: node::Parent<'d>,
        child: ready::ReservedKey<'d>,
        chain: &'lease ready::Chain,
    ) -> Self {
        Self {
            held: mem::Lease::open(Recycle { parent, chain }, child),
        }
    }

    pub fn bind<I: local::Index>(
        self,
        endpoint: &topology::Endpoint<'d, I>,
        index: I,
    ) -> Child<'d> {
        let (Recycle { parent, .. }, child) = self.held.into_parts();
        Child(bind(parent, child, endpoint, index))
    }
}

fn bind<'d, I: local::Index>(
    parent: node::Parent<'d>,
    held: ready::ReservedKey<'d>,
    endpoint: &topology::Endpoint<'d, I>,
    local: I,
) -> ready::NodeKey<'d> {
    let slots = &parent.driver().ready().arena().entries.slots;
    let root = endpoint.key();
    let staged = slots.node(held, parent.key(), root, local.encode());
    ready::Root::get(slots, root).attach(staged)
}

impl<'d> Return for Recycle<'_, 'd> {
    type Item = ready::ReservedKey<'d>;

    fn return_item(self, child: Self::Item) {
        self.parent.return_lease(child, self.chain);
    }
}

const _: () = {
    assert!(size_of::<Admission<'static>>() == 3 * size_of::<usize>());
    assert!(size_of::<Option<Admission<'static>>>() == size_of::<Admission<'static>>());
    assert!(size_of::<Lease<'static, 'static>>() == 4 * size_of::<usize>());
    assert!(size_of::<Option<Lease<'static, 'static>>>() == size_of::<Lease<'static, 'static>>());
};

const _: () = assert!(size_of::<mem::raw::Storage<Child<'static>>>() == size_of::<u64>());
