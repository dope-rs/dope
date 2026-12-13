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
    task::Fiber,
    task::context,
    task::context::wake,
    task::storage::slots,
};

type Index<const N: usize> = array::Index<N, NonZero<u16>>;

/// Failure to reserve the exact driver task domain for a group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Error(node::Error);

#[must_use = "a group drive failure must be handled"]
pub struct Drive<const N: usize> {
    completed: bits::Set<Index<N>, N>,
    pub error: Option<Error>,
}

impl<const N: usize> Drive<N> {
    pub fn completed(&self) -> array::Len<N> {
        self.completed.len()
    }
}

/// Inline streaming group for 1 through 16 homogeneous fibers.
/// Slots, bindings, readiness, and membership stay resident; wakes produced
/// while polling enter the next stable batch.
#[pin_project::pin_project]
pub struct Group<'d, F, const N: usize> {
    #[pin]
    bindings: binding::Bindings<'d, F, N>,
    root: pool::Root<'d>,
}

impl Error {
    /// Returns the exact driver-domain failure without conversion or erasure.
    pub const fn domain(&self) -> &node::Error {
        &self.0
    }
}

impl<'d, F, const N: usize> Group<'d, F, N> {
    /// Reserves the exact driver task domain without allocating group storage.
    pub fn try_new<'a, B>(
        target: slot::Vacant<'a, Self, B>,
        parent: wake::RootWaker<'d>,
    ) -> Result<slot::Occupied<'a, Self, B>, Error> {
        let (bank, root) = Self::admit(parent)?;
        Ok(target.insert(Self {
            bindings: bank.into_slots(),
            root,
        }))
    }

    /// Reserves the task domain and schedules every input in array order.
    pub fn try_with<'a, B>(
        target: slot::Vacant<'a, Self, B>,
        parent: wake::RootWaker<'d>,
        fibers: [F; N],
    ) -> Result<slot::Occupied<'a, Self, B>, Error> {
        let (bank, root) = Self::admit(parent)?;
        bank.wake(root);
        Ok(target.insert(Self {
            bindings: bank.with_slots(fibers),
            root,
        }))
    }

    fn admit(parent: wake::RootWaker<'d>) -> Result<(binding::Bank<'d, N>, pool::Root<'d>), Error> {
        let parent: wake::Waker<'d> = parent.into();
        let ready = topology::Endpoint::try_new(parent.0).map_err(Error)?;
        let (pool, root) = pool::Pool::try_rooted(parent.0).map_err(Error)?;
        Ok((binding::Bank::new(pool, ready), root))
    }

    pub fn len(&self) -> array::Len<N> {
        self.bindings.len()
    }

    /// Whether an inserted or woken member is ready for a stable batch.
    pub fn is_ready(&self) -> bool {
        self.bindings.is_ready()
    }

    /// Borrows the group exclusively only when one inline slot is available.
    pub fn vacant(self: pin::Pin<&mut Self>) -> Option<binding::Vacant<'_, 'd, F, N>> {
        let this = self.project();
        this.bindings.vacant(*this.root)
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
    bindings: binding::Slots<'group, 'd, F, N>,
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
        let this = group.project();
        let (bank, bindings) = this.bindings.split();
        Self {
            bindings,
            root: *this.root,
            endpoint: bank.parts().1.drain(),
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
            let done = if let Some(start) = self.bindings.fresh() {
                if !self.initial && self.context.work().permit().is_none() {
                    self.context.requeue();
                    return None;
                }
                self.initial = false;
                let binding = match start.try_bind(self.root) {
                    Ok(binding) => binding,
                    Err(error) => {
                        self.output.get_mut().error.get_or_insert(Error(error));
                        return None;
                    }
                };
                poll_member(binding, self.context)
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
                let Some(binding) = self.bindings.resume(wake) else {
                    continue;
                };
                poll_member(binding, self.context)
            };
            if let Some((index, output)) = done {
                self.output.get_mut().completed.insert(index);
                return Some(output);
            }
        }
        if self.bindings.is_ready() {
            self.context.requeue();
        }
        None
    }
}

fn poll_member<'d, F: Fiber<'d>, const N: usize>(
    mut binding: impl binding::Binding<'d, F, N>,
    context: &mut context::Context<'_, 'd>,
) -> Option<(Index<N>, F::Output)> {
    let (fiber, parent) = binding.parts();
    let Poll::Ready(output) = slots::poll(fiber, context, parent) else {
        return None;
    };
    Some((binding.complete(), output))
}
