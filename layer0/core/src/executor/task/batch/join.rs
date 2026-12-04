use core::{convert, pin, task::Poll};

use o3::depot::array;

use crate::{
    driver::schedule::{
        app,
        ready::{
            task,
            task::{pool, topology},
        },
    },
    executor::task::context::{self, wake},
    executor::task::{Fiber, Ready},
    executor::task::{
        batch::{Error, Index, Pool, RootError, Tag, state},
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
    table: slots::Table<'d, F, F::Output, N>,
    pool: &'pool Pool<'d, N>,
    state: state::State<N>,
    root: Option<pool::Root<'d>>,
}

impl<'pool, 'd, F, const N: usize> Join<'pool, 'd, F, N>
where
    F: Fiber<'d>,
{
    /// Builds an empty fixed-capacity batch.
    pub fn new(pool: &'pool mut Pool<'d, N>) -> Self {
        Self::from_table(pool, slots::Table::vacant(), array::Len::ZERO)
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
        Self::from_table(pool, slots::Table::from_map(input, make), array::Len::MAX)
    }

    /// Builds a full batch without materializing an intermediate fiber array.
    pub fn from_fn(pool: &'pool mut Pool<'d, N>, make: impl FnMut(Index<N>) -> F) -> Self {
        Self::from_table(pool, slots::Table::from_fn(make), array::Len::MAX)
    }

    fn from_table(
        pool: &'pool mut Pool<'d, N>,
        table: slots::Table<'d, F, F::Output, N>,
        len: array::Len<N>,
    ) -> Self {
        Self {
            table,
            pool,
            state: state::State::new(len),
            root: None,
        }
    }

    pub fn try_push(&mut self, fiber: F) -> Result<(), F> {
        let Some(state) = self.state.vacancy() else {
            return Err(fiber);
        };
        let index = slots::Index::from_vacant(state.slot());
        // SAFETY: only this owner pairs its table and admitted prefix. Empty
        // construction initializes every entry as vacant; full construction has
        // no vacancy. Each insertion fills exactly the next entry and commits
        // that same prefix. This exclusive borrow cannot overlap a pinned poll,
        // cancellation, or another insertion.
        let entry = unsafe { slots::raw::Vacant::new(&mut self.table, index) };
        entry.insert(fiber);
        state.commit();
        Ok(())
    }

    fn fail(
        mut self: pin::Pin<&mut Self>,
        error: Error,
    ) -> Poll<Result<array::IntoIter<F::Output, N>, Error>> {
        let root = self.as_mut().project().root.take();
        if let Some(root) = root {
            self.cancel(root);
        }
        Poll::Ready(Err(error))
    }

    fn cancel(self: pin::Pin<&mut Self>, root: pool::Root<'d>) {
        let mut this = self.project();
        let pool = *this.pool;
        for index in slots::Index::until(this.state.next()) {
            let (slot, bindings) = this.table.as_mut().parts(index);
            if let Some(live) = slot.live() {
                if let Some(bound) = task::raw::Binding::get(bindings.at(index)) {
                    // SAFETY: this node was admitted by this exact pool and root.
                    unsafe { bound.reclaim_pool(&pool.tasks, root) };
                }
                live.discard();
            }
        }
    }
}

fn poll_slot<'turn, 'd: 'turn, F, const N: usize>(
    mut table: pin::Pin<&mut slots::Table<'d, F, F::Output, N>>,
    context: &mut context::Context<'turn, 'd>,
    index: slots::Index<N>,
    edge: topology::Edge<'_, 'd, slots::Index<N>>,
    pool: &pool::Pool<'d, Tag, N>,
    root: pool::Root<'d>,
) -> Result<state::Completion, task::Error>
where
    F: Fiber<'d>,
{
    let (slot, bindings) = table.as_mut().parts(index);
    let Some(mut live) = slot.live() else {
        return Ok(state::Completion::Pending);
    };
    let node = bindings.at(edge.local());
    let bound = match task::raw::Binding::get(node) {
        Some(bound) => bound,
        None => {
            let admit = pool.try_admit(root)?;
            // SAFETY: this vacant pinned node and edge belong to this pool.
            unsafe { task::raw::Binding::bind_leased(node, admit, edge) }
        }
    };
    let wake = wake::Waker::from_parent(bound.waker());
    let poll = {
        let mut child = context.child(wake);
        F::poll(context::PollCall {
            fiber: live.fiber(),
            context: &mut child,
        })
    };
    let Poll::Ready(output) = poll else {
        return Ok(state::Completion::Pending);
    };
    // SAFETY: this node was admitted by this exact pool and root.
    unsafe { bound.reclaim_pool(pool, root) };
    live.complete(output);
    Ok(state::Completion::Ready)
}

impl<'pool, 'd, F, const N: usize> Fiber<'d> for Join<'pool, 'd, F, N>
where
    F: Fiber<'d>,
{
    type Output = Result<array::IntoIter<F::Output, N>, Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (mut owner, context) = call.into_parts();
        let done = 'complete: {
            let mut this = owner.as_mut().project();
            if let Some(done) = this.state.completed() {
                break 'complete done;
            }

            let pool = *this.pool;
            let root = match pool::Root::try_new(context.waker().0) {
                Ok(root) => root,
                Err(error) => return owner.fail(Error::Root(RootError::Invalid(error))),
            };
            match *this.root {
                None => *this.root = Some(root),
                Some(active) if active == root => {}
                Some(active) => {
                    return owner.fail(Error::Root(RootError::Changed {
                        active: active.id(),
                        observed: root.id(),
                    }));
                }
            }

            let mut initial = true;
            while let Some(fresh) = this.state.fresh() {
                let index = slots::Index::from_vacant(fresh.slot());
                if initial {
                    initial = false;
                } else if matches!(context.try_continue(), context::Continue::Exhausted) {
                    context.requeue();
                    return Poll::Pending;
                }
                let attach = pool.ready.attach(index);
                let complete = match poll_slot(
                    this.table.as_mut(),
                    &mut *context,
                    index,
                    attach,
                    &pool.tasks,
                    root,
                ) {
                    Ok(complete) => complete,
                    Err(error) => return owner.fail(Error::Task(error)),
                };
                if let state::Status::Done(done) = fresh.commit(complete) {
                    break 'complete done;
                }
            }

            let Some(mut drain) = pool.ready.drain() else {
                return Poll::Pending;
            };
            loop {
                let pending = match this.state.pending() {
                    state::PendingState::Live(pending) => pending,
                    state::PendingState::Done(done) => break 'complete done,
                };
                let index = if initial {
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
                let attach = pool.ready.attach(index);
                let complete = match poll_slot(
                    this.table.as_mut(),
                    &mut *context,
                    index,
                    attach,
                    &pool.tasks,
                    root,
                ) {
                    Ok(complete) => complete,
                    Err(error) => {
                        drop(drain);
                        return owner.fail(Error::Task(error));
                    }
                };
                if let state::Status::Done(done) = pending.commit(complete) {
                    break 'complete done;
                }
            }
            if !pool.ready.is_empty() {
                drop(drain);
                context.requeue();
            }
            return Poll::Pending;
        };
        let output = owner.as_mut().project().table.drain_exact(done);
        *owner.as_mut().project().root = None;
        Poll::Ready(Ok(output))
    }
}

#[pin_project::pinned_drop]
impl<'d, F, const N: usize> PinnedDrop for Join<'_, 'd, F, N>
where
    F: Fiber<'d>,
{
    fn drop(mut self: pin::Pin<&mut Self>) {
        let root = self.as_mut().project().root.take();
        if let Some(root) = root {
            self.cancel(root);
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
