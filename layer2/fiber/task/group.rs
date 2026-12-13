use core::{mem, num::NonZero, pin, task::Poll};

use o3::{
    depot::{array, array::bits},
    mem::slot,
};

use crate::{
    driver::schedule::{
        app,
        ready::node::{self, binding, pool, topology},
    },
    task::context,
    task::context::wake,
    task::storage::slots,
    task::{Fiber, batch},
};

type Index<const N: usize> = array::Index<N, NonZero<u16>>;

#[must_use = "a group drive failure must be handled"]
pub struct Drive<const N: usize> {
    completed: bits::Set<Index<N>, N>,
    pub error: Option<node::Error>,
}

impl<const N: usize> Drive<N> {
    pub fn completed(&self) -> array::Len<N> {
        self.completed.len()
    }
}

/// Inline streaming group for 1 through 16 homogeneous fibers.
/// Slots, bindings, readiness, and membership stay resident; wakes produced
/// while polling enter the next stable batch.
#[pin_project::pin_project(PinnedDrop)]
pub struct Group<'d, F, const N: usize> {
    bank: batch::Pool<'d, N>,
    #[pin]
    rows: bits::Slots<F, binding::Child<'d>, N>,
    root: pool::Root<'d>,
}

impl<'d, F, const N: usize> Group<'d, F, N> {
    /// Reserves the exact driver task domain without allocating group storage.
    pub fn try_new<'a, B>(
        target: slot::Vacant<'a, Self, B>,
        parent: wake::RootWaker<'d>,
    ) -> Result<slot::Occupied<'a, Self, B>, node::Error> {
        let (bank, root) = Self::admit(parent)?;
        Ok(target.insert(Self {
            bank,
            rows: bits::Slots::default(),
            root,
        }))
    }

    /// Reserves the task domain and schedules every input in array order.
    pub fn try_with<'a, B>(
        target: slot::Vacant<'a, Self, B>,
        parent: wake::RootWaker<'d>,
        fibers: [F; N],
    ) -> Result<slot::Occupied<'a, Self, B>, node::Error> {
        let (bank, root) = Self::admit(parent)?;
        bank.nodes.parent(root).wake();
        Ok(target.insert(Self {
            bank,
            rows: bits::Slots::from(fibers),
            root,
        }))
    }

    fn admit(
        parent: wake::RootWaker<'d>,
    ) -> Result<(batch::Pool<'d, N>, pool::Root<'d>), node::Error> {
        let parent: wake::Waker<'d> = parent.into();
        let ready = topology::Endpoint::try_new(parent.0)?;
        let root = pool::Root::try_new(parent.0)?;
        Ok((batch::Pool::reserve(parent.0, ready)?, root))
    }

    pub fn len(&self) -> array::Len<N> {
        self.rows.len()
    }

    /// Whether an inserted or woken member is ready for a stable batch.
    pub fn is_ready(&self) -> bool {
        self.rows.is_ready() || !self.bank.ready.is_empty()
    }

    /// Borrows the group exclusively only when one inline slot is available.
    pub fn vacant(self: pin::Pin<&mut Self>) -> Option<Vacant<'_, 'd, F, N>> {
        let this = self.project();
        Some(Vacant {
            row: this.rows.vacant()?,
            parent: this.bank.nodes.parent(*this.root),
        })
    }
}

#[must_use = "a vacancy must be filled before the fiber can run"]
pub struct Vacant<'a, 'd, F, const N: usize> {
    row: bits::Vacant<'a, F, binding::Child<'d>, N>,
    parent: node::Parent<'d>,
}

impl<F, const N: usize> Vacant<'_, '_, F, N> {
    pub fn insert(self, value: F) {
        self.row.insert(value);
        self.parent.wake();
    }
}

#[pin_project::pinned_drop]
impl<F, const N: usize> PinnedDrop for Group<'_, F, N> {
    fn drop(self: pin::Pin<&mut Self>) {
        let mut this = self.project();
        while let Some((key, row)) = this.rows.as_mut().cancel() {
            let claim = key.map(|child| this.bank.reclaim(child));
            row.complete(matches!(claim, Some(None)));
        }
    }
}

impl<'d, F, const N: usize> Group<'d, F, N>
where
    F: Fiber<'d>,
{
    pub fn drive_ready<'group, 'out, 'call, 'turn>(
        self: pin::Pin<&'group mut Self>,
        context: &'call mut context::Context<'turn, 'd>,
        output: slot::Vacant<'out, Drive<N>>,
    ) -> Drain<'group, 'out, 'call, 'turn, 'd, F, N>
    where
        'd: 'turn,
    {
        Drain::new(self, context, output, false)
    }

    pub fn drive_admit<'group, 'out, 'call, 'turn>(
        self: pin::Pin<&'group mut Self>,
        admit: context::Admission<'call, 'turn, 'd>,
        output: slot::Vacant<'out, Drive<N>>,
    ) -> Drain<'group, 'out, 'call, 'turn, 'd, F, N>
    where
        'd: 'turn,
    {
        Drain::new(self, admit.into_context(), output, true)
    }
}

const _: () = assert!(mem::size_of::<Drive<16>>() == 4 * mem::size_of::<usize>());

pub struct Drain<'group, 'out, 'call, 'turn, 'd: 'turn, F, const N: usize> {
    bank: &'group batch::Pool<'d, N>,
    rows: pin::Pin<&'group mut bits::Slots<F, binding::Child<'d>, N>>,
    root: pool::Root<'d>,
    endpoint: Option<topology::Drain<'group, 'd, Index<N>>>,
    context: &'call mut context::Context<'turn, 'd>,
    output: slot::Occupied<'out, Drive<N>>,
    initial: bool,
}

impl<'group, 'out, 'call, 'turn, 'd, F, const N: usize>
    Drain<'group, 'out, 'call, 'turn, 'd, F, N>
{
    fn new(
        group: pin::Pin<&'group mut Group<'d, F, N>>,
        context: &'call mut context::Context<'turn, 'd>,
        output: slot::Vacant<'out, Drive<N>>,
        initial: bool,
    ) -> Self {
        let mut this = group.project();
        this.rows.as_mut().advance();
        Self {
            rows: this.rows,
            root: *this.root,
            endpoint: this.bank.ready.drain(),
            bank: this.bank,
            context,
            output: output.insert(Drive {
                completed: bits::Set::EMPTY,
                error: None,
            }),
            initial,
        }
    }

    pub fn finish(
        self,
    ) -> (
        slot::Occupied<'out, Drive<N>>,
        &'call mut context::Context<'turn, 'd>,
    ) {
        let Self {
            endpoint,
            context,
            output,
            ..
        } = self;
        drop(endpoint);
        (output, context)
    }
}

impl<'d, F: Fiber<'d>, const N: usize> Iterator for Drain<'_, '_, '_, '_, 'd, F, N> {
    type Item = F::Output;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let nodes = &self.bank.nodes;
            let (index, output) = if let Some(mut row) = self.rows.as_mut().fresh() {
                if !self.initial && self.context.work().permit().is_none() {
                    self.context.requeue();
                    return None;
                }
                self.initial = false;
                let child = match self.bank.try_bind(self.root, row.position()) {
                    Ok(child) => child,
                    Err(error) => {
                        row.defer();
                        self.output.get_mut().error.get_or_insert(error);
                        return None;
                    }
                };
                let Poll::Ready(value) = slots::poll(row.pin(), self.context, nodes.target(&child))
                else {
                    row.pending(child);
                    continue;
                };
                let claim = self.bank.reclaim(child);
                (row.complete(claim.is_none()), value)
            } else {
                let Some(endpoint) = self.endpoint.as_mut() else {
                    break;
                };
                let wake = if self.initial {
                    let Some(wake) = endpoint.pop() else {
                        break;
                    };
                    self.initial = false;
                    wake
                } else {
                    match endpoint.next(self.context.work()) {
                        app::Next::Item(wake, _permit) => wake,
                        app::Next::Empty => break,
                        app::Next::Exhausted(_) => {
                            self.context.requeue();
                            return None;
                        }
                    }
                };
                let Some(mut row) = self.rows.as_mut().registered(wake.local()) else {
                    continue;
                };
                let Some(parent) = nodes.resume(wake, row.key()) else {
                    continue;
                };
                let Poll::Ready(value) = slots::poll(row.pin(), self.context, parent) else {
                    continue;
                };
                let (child, row) = row.detach();
                let claim = self.bank.reclaim(child);
                (row.complete(claim.is_none()), value)
            };
            self.output.get_mut().completed.insert(index);
            return Some(output);
        }
        if self.rows.is_ready() || !self.bank.ready.is_empty() {
            self.context.requeue();
        }
        None
    }
}
