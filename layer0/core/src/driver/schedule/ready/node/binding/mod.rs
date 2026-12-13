pub mod phase;
mod root;

use core::{num::NonZero, pin::Pin};
use o3::{
    depot::array::{self, bits},
    mem::{self, Return, lease::Open},
};
pub use root::Root;

use crate::driver::schedule::ready::{
    self,
    node::{
        self, pool,
        topology::{self, local},
    },
};

pub trait Binding<'d, F, const N: usize> {
    fn parts(&mut self) -> (Pin<&mut F>, node::Parent<'d>);
    fn complete(self) -> Index<N>;
}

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
        Ok(Root {
            state: mem::Lease::new(self.bind(endpoint, local), ()),
        })
    }

    fn bind<I: local::Index>(self, endpoint: &topology::Endpoint<'d, I>, local: I) -> State<'d> {
        let (Release(parent), held) = self.held.into_parts();
        let slots = &parent.driver().ready().arena().entries.slots;
        let root = endpoint.key();
        let staged = slots.node(held, parent.key(), root, local.encode());
        let child = ready::Root::get(slots, root).attach(staged);
        State { parent, child }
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

    pub(super) fn take(self) -> Admission<'d> {
        let (Recycle { parent, .. }, child) = self.held.into_parts();
        Admission::new(parent, child)
    }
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

type Index<const N: usize> = array::Index<N, NonZero<u16>>;

const _: () = {
    assert!(size_of::<Index<1>>() == size_of::<u16>());
    assert!(size_of::<Option<Index<1>>>() == size_of::<u16>());
};

pub struct Bank<'d, const N: usize> {
    pool: pool::Pool<'d, N>,
    ready: topology::Endpoint<'d, Index<N>>,
}

#[pin_project::pin_project(PinnedDrop)]
pub struct Bindings<'d, F, const N: usize> {
    owner: Bank<'d, N>,
    #[pin]
    rows: bits::Slots<F, ready::NodeKey<'d>, N>,
}

pub struct Slots<'a, 'd, F, const N: usize> {
    owner: &'a Bank<'d, N>,
    rows: Pin<&'a mut bits::Slots<F, ready::NodeKey<'d>, N>>,
}

#[must_use = "a vacancy must be filled before the fiber can run"]
pub struct Vacant<'a, 'd, F, const N: usize> {
    owner: &'a Bank<'d, N>,
    root: pool::Root<'d>,
    row: bits::Vacant<'a, F, ready::NodeKey<'d>, N>,
}

pub struct Start<'a, 'd, F, const N: usize> {
    owner: &'a Bank<'d, N>,
    row: bits::Fresh<'a, F, ready::NodeKey<'d>, N>,
}

struct Initial<T>(T);

struct Active<'a, 'd, F, const N: usize> {
    pool: &'a pool::Pool<'d, N>,
    row: bits::Registered<'a, F, ready::NodeKey<'d>, N>,
    id: ready::Key<'d>,
}

impl<'d, const N: usize> Bank<'d, N> {
    const VALID: () = assert!(N > 0 && N <= u16::MAX as usize);

    pub fn new(pool: pool::Pool<'d, N>, ready: topology::Endpoint<'d, Index<N>>) -> Self {
        Self { pool, ready }
    }

    pub fn parts(&self) -> (&pool::Pool<'d, N>, &topology::Endpoint<'d, Index<N>>) {
        (&self.pool, &self.ready)
    }

    pub fn into_slots<F>(self) -> Bindings<'d, F, N> {
        let () = Self::VALID;
        Bindings {
            owner: self,
            rows: bits::Slots::default(),
        }
    }

    pub fn with_slots<F>(self, values: [F; N]) -> Bindings<'d, F, N> {
        Bindings {
            owner: self,
            rows: bits::Slots::from(values),
        }
    }

    pub fn wake(&self, root: pool::Root<'d>) {
        self.pool.parent(root).wake();
    }

    fn try_bind(
        &self,
        root: pool::Root<'d>,
        index: Index<N>,
    ) -> Result<ready::NodeKey<'d>, node::Error> {
        let (pool, ready) = self.parts();
        Ok(pool.try_admit(root)?.take().bind(ready, index).child)
    }

    fn is_ready<F>(&self, rows: &bits::Slots<F, ready::NodeKey<'d>, N>) -> bool {
        rows.is_ready() || !self.ready.is_empty()
    }
}

impl<'d, F, const N: usize> Bindings<'d, F, N> {
    pub fn len(&self) -> array::Len<N> {
        self.rows.len()
    }

    pub fn is_ready(&self) -> bool {
        self.owner.is_ready(&self.rows)
    }

    pub fn vacant(self: Pin<&mut Self>, root: pool::Root<'d>) -> Option<Vacant<'_, 'd, F, N>> {
        let this = self.project();
        Some(Vacant {
            owner: this.owner,
            root,
            row: this.rows.vacant()?,
        })
    }

    fn slots(self: Pin<&mut Self>) -> Slots<'_, 'd, F, N> {
        let this = self.project();
        Slots {
            owner: this.owner,
            rows: this.rows,
        }
    }

    pub fn split(self: Pin<&mut Self>) -> (&Bank<'d, N>, Slots<'_, 'd, F, N>) {
        let mut slots = self.slots();
        slots.rows.as_mut().advance();
        (slots.owner, slots)
    }
}

#[pin_project::pinned_drop]
impl<F, const N: usize> PinnedDrop for Bindings<'_, F, N> {
    fn drop(self: Pin<&mut Self>) {
        let mut slots = self.slots();
        while slots.cancel().is_some() {}
    }
}

impl<F, const N: usize> Vacant<'_, '_, F, N> {
    pub fn insert(self, value: F) {
        self.row.insert(value);
        self.owner.wake(self.root);
    }
}

impl<'pool, 'd, F, const N: usize> Slots<'pool, 'd, F, N> {
    pub fn is_ready(&self) -> bool {
        self.owner.is_ready(&self.rows)
    }

    pub fn fresh(&mut self) -> Option<Start<'_, 'd, F, N>> {
        Some(Start {
            owner: self.owner,
            row: self.rows.as_mut().fresh()?,
        })
    }

    pub fn resume(
        &mut self,
        wake: topology::Wake<'d, Index<N>>,
    ) -> Option<impl Binding<'d, F, N> + '_> {
        let row = self.rows.as_mut().registered(wake.local())?;
        let id = wake.identify(row.key())?;
        Some(Active {
            pool: &self.owner.pool,
            row,
            id,
        })
    }

    pub fn cancel(&mut self) -> Option<Option<node::Reclaim<'pool, 'd, N>>> {
        let (key, row) = self.rows.as_mut().cancel()?;
        let claim = key.map(|key| self.owner.pool.reclaim(key));
        row.complete(matches!(claim, Some(node::Reclaim::Retired)));
        Some(claim)
    }
}

impl<'d, F, const N: usize> Start<'_, 'd, F, N> {
    pub fn try_bind(self, root: pool::Root<'d>) -> Result<impl Binding<'d, F, N>, node::Error> {
        match self.owner.try_bind(root, self.row.position()) {
            Ok(child) => Ok(mem::Lease::open(Initial(self), child)),
            Err(error) => {
                self.row.defer();
                Err(error)
            }
        }
    }
}

impl<'d, F, const N: usize> Return for Initial<Start<'_, 'd, F, N>> {
    type Item = ready::NodeKey<'d>;

    fn return_item(self, key: Self::Item) {
        self.0.row.pending(key);
    }
}

impl<'d, F, const N: usize> Binding<'d, F, N> for mem::Lease<Initial<Start<'_, 'd, F, N>>, Open> {
    fn parts(&mut self) -> (Pin<&mut F>, node::Parent<'d>) {
        let (Initial(start), key) = self.parts_mut();
        (start.row.pin(), start.owner.pool.waker(key.key()))
    }

    fn complete(self) -> Index<N> {
        let (Initial(start), key) = self.into_parts();
        let claim = start.owner.pool.reclaim(key);
        start.row.complete(matches!(claim, node::Reclaim::Retired))
    }
}

impl<'d, F, const N: usize> Binding<'d, F, N> for Active<'_, 'd, F, N> {
    fn parts(&mut self) -> (Pin<&mut F>, node::Parent<'d>) {
        (self.row.pin(), self.pool.waker(self.id))
    }

    fn complete(self) -> Index<N> {
        let (key, row) = self.row.detach();
        let claim = self.pool.reclaim(key);
        row.complete(matches!(claim, node::Reclaim::Retired))
    }
}

const _: () = {
    assert!(size_of::<mem::raw::Storage<ready::NodeKey<'static>>>() == size_of::<u64>());
};
