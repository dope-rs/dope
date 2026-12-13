use std::{num::NonZero, task::Poll};

use o3::{depot::array::Index, mem::Lease};

use crate::{
    driver::schedule::ready::node::{self, binding, pool, topology},
    task::Fiber,
    task::batch,
    task::context::{PollCall, wake},
};

/// Reusable driver-scoped task credits and stable-ready storage.
pub struct Pool<'d, const N: usize> {
    pub(in crate::task) nodes: pool::Chain<'d>,
    pub(in crate::task) ready: topology::Endpoint<'d, Index<N, NonZero<u16>>>,
}

impl<'d, const N: usize> Pool<'d, N> {
    /// Reserves a batch pool under an existing driver-owned root.
    pub fn try_new(parent: wake::RootWaker<'d>) -> Result<Self, batch::Error> {
        let parent: wake::Waker<'d> = parent.into();
        let ready = topology::Endpoint::try_new(parent.0).map_err(batch::Error::Task)?;
        Self::reserve(parent.0, ready).map_err(batch::Error::Task)
    }

    pub(in crate::task) fn reserve(
        parent: node::Parent<'d>,
        ready: topology::Endpoint<'d, Index<N, NonZero<u16>>>,
    ) -> Result<Self, node::Error> {
        let count = NonZero::new(N).ok_or(node::Error::Capacity {
            requested: NonZero::<usize>::MIN,
            available: 0,
        })?;
        let nodes = pool::Chain::try_take(parent, count)?;
        Ok(Self { nodes, ready })
    }

    pub(in crate::task) fn try_bind(
        &self,
        root: pool::Root<'d>,
        index: Index<N, NonZero<u16>>,
    ) -> Result<binding::Child<'d>, node::Error> {
        Ok(self.nodes.try_admit(root)?.bind(&self.ready, index))
    }

    #[must_use = "hold the credit through completion or cancellation"]
    pub(in crate::task) fn reclaim(
        &self,
        child: binding::Child<'d>,
    ) -> Option<Lease<&pool::Chain<'d>>> {
        Some(Lease::new(&self.nodes, self.ready.detach(child)?))
    }

    /// Reserves one reusable fixed-capacity batch pool in the current driver.
    pub fn acquire() -> impl Fiber<'d, Output = Result<Self, batch::Error>> {
        Acquire::<N>
    }
}

struct Acquire<const N: usize>;

impl<'d, const N: usize> Fiber<'d> for Acquire<N> {
    type Output = Result<Pool<'d, N>, batch::Error>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        Poll::Ready(Pool::try_new(call.into_context().root_waker()))
    }
}

const _: () =
    assert!(core::mem::size_of::<Pool<'static, 1>>() == 5 * core::mem::size_of::<usize>());
const _: () = assert!(
    core::mem::size_of::<Pool<'static, 4096>>() == core::mem::size_of::<Pool<'static, 1>>()
);
