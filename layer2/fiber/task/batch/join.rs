use core::{convert, num::NonZero, pin, task::Poll};

use o3::depot::array;

use crate::{
    driver::schedule::{
        app,
        ready::node::{binding::phase, pool},
    },
    task::context,
    task::{Fiber, Ready},
    task::{
        batch::{Error, Pool, RootError},
        storage::slots,
    },
};

/// One ordered, fixed-capacity group of homogeneous fibers.
#[pin_project::pin_project(PinnedDrop)]
#[must_use = "a fiber does nothing unless it is driven"]
pub struct Join<'pool, 'd, F, const N: usize>
where
    F: Fiber<'d>,
{
    #[pin]
    rows: phase::Phase<'pool, 'd, F, F::Output, N>,
    root: Option<pool::Root<'d>>,
}

impl<'pool, 'd, F, const N: usize> Join<'pool, 'd, F, N>
where
    F: Fiber<'d>,
{
    /// Builds an empty fixed-capacity batch.
    pub fn new(pool: &'pool mut Pool<'d, N>) -> Self {
        Self {
            rows: phase::Phase::new(&mut pool.0),
            root: None,
        }
    }

    /// Builds a batch containing every fiber in array order.
    pub fn from_array(pool: &'pool mut Pool<'d, N>, fibers: [F; N]) -> Self {
        Self::from_map(pool, fibers, convert::identity)
    }

    /// Consumes each input in array order, constructing every fiber before returning.
    pub fn from_map<P>(
        pool: &'pool mut Pool<'d, N>,
        input: [P; N],
        make: impl FnMut(P) -> F,
    ) -> Self {
        Self {
            rows: phase::Phase::from_map(&mut pool.0, input, make),
            root: None,
        }
    }

    /// Builds a full batch without materializing an intermediate fiber array.
    pub fn from_fn(
        pool: &'pool mut Pool<'d, N>,
        make: impl FnMut(array::Index<N, NonZero<u16>>) -> F,
    ) -> Self {
        Self {
            rows: phase::Phase::from_fn(&mut pool.0, make),
            root: None,
        }
    }

    pub fn try_push(&mut self, fiber: F) -> Result<(), F> {
        self.rows.try_push(fiber)
    }
}

fn poll_slot<'d, F: Fiber<'d>>(
    mut slot: impl phase::Active<'d, F, F::Output>,
    context: &mut context::Context<'_, 'd>,
) -> Poll<()> {
    let (fiber, parent) = slot.parts();
    let Poll::Ready(output) = slots::poll(fiber, context, parent) else {
        return Poll::Pending;
    };
    slot.complete(output);
    Poll::Ready(())
}

impl<'d, F, const N: usize> Fiber<'d> for Join<'_, 'd, F, N>
where
    F: Fiber<'d>,
{
    type Output = Result<array::IntoIter<F::Output, N>, Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (owner, context) = call.into_parts();
        let mut this = owner.project();
        let done = 'complete: {
            if let Some(done) = this.rows.as_mut().completed() {
                break 'complete Ok(done);
            }

            let root = match pool::Root::try_new(context.waker().0) {
                Ok(root) => root,
                Err(error) => break 'complete Err(Error::Root(RootError::Invalid(error))),
            };
            match *this.root {
                None => *this.root = Some(root),
                Some(active) if active == root => {}
                Some(active) => {
                    break 'complete Err(Error::Root(RootError::Changed {
                        active: active.id(),
                        observed: root.id(),
                    }));
                }
            }

            let mut initial = true;
            while let Some(fresh) = this.rows.as_mut().fresh() {
                if initial {
                    initial = false;
                } else if matches!(context.try_continue(), context::Continue::Exhausted) {
                    return Poll::Pending;
                }
                let slot = match fresh.try_bind(root) {
                    Ok(slot) => slot,
                    Err(error) => break 'complete Err(Error::Task(error)),
                };
                if poll_slot(slot, context).is_ready()
                    && let Some(done) = this.rows.as_mut().completed()
                {
                    break 'complete Ok(done);
                }
            }

            let ready = this.rows.ready();
            let Some(mut drain) = ready.drain() else {
                return Poll::Pending;
            };
            loop {
                let wake = if initial {
                    let Some(index) = drain.pop() else {
                        break;
                    };
                    initial = false;
                    index
                } else {
                    match drain.next(context.work()) {
                        app::Next::Item(index, _permit) => index,
                        app::Next::Empty => break,
                        app::Next::Exhausted(_) => {
                            drop(drain);
                            context.requeue();
                            return Poll::Pending;
                        }
                    }
                };
                let Some(slot) = this.rows.as_mut().resume(wake) else {
                    continue;
                };
                if poll_slot(slot, context).is_ready()
                    && let Some(done) = this.rows.as_mut().completed()
                {
                    break 'complete Ok(done);
                }
            }
            if !ready.is_empty() {
                drop(drain);
                context.requeue();
            }
            return Poll::Pending;
        };
        match done {
            Ok(done) => {
                *this.root = None;
                Poll::Ready(Ok(done.take()))
            }
            Err(error) => {
                if this.root.take().is_some() {
                    this.rows.cancel();
                }
                Poll::Ready(Err(error))
            }
        }
    }
}

#[pin_project::pinned_drop]
impl<'d, F, const N: usize> PinnedDrop for Join<'_, 'd, F, N>
where
    F: Fiber<'d>,
{
    fn drop(self: pin::Pin<&mut Self>) {
        if self.root.is_some() {
            self.project().rows.cancel();
        }
    }
}

const _: () = {
    use core::mem;

    let word = mem::size_of::<usize>();
    assert!(mem::size_of::<Join<'static, 'static, Ready<()>, 0>>() == 4 * word);
    assert!(mem::align_of::<Join<'static, 'static, Ready<()>, 0>>() == word);
    assert!(mem::size_of::<Option<Join<'static, 'static, Ready<()>, 0>>>() == 4 * word);
};
