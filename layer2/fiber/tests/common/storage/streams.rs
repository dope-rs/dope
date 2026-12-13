use std::{cell::Cell, mem, ops::ControlFlow, pin::Pin, ptr::NonNull, task::Poll};

use dope::core::driver;
use dope_fiber::task::{
    Ready, Stream, context, context::Child, context::PollCall, context::wake::Waker,
    storage::fixed::schedule::entry,
};
use o3::mem::slot::{Leaf, Sum};

use crate::common::storage::policies::owner::Tasks;

#[derive(Debug, Eq, PartialEq)]
pub struct Failure(pub u8);

type Item = Result<u8, Failure>;

#[derive(Debug, Eq, PartialEq)]
pub enum Done {
    Fixed,
    Stream,
}

#[derive(Default)]
pub struct State<'d> {
    pub polls: Cell<usize>,
    pub drops: Cell<usize>,
    pub wake: Cell<Option<Waker<'d>>>,
    address: Cell<Option<NonNull<()>>>,
}

#[pin_project::pin_project(PinnedDrop, !Unpin)]
pub struct Producer<'a, 'd> {
    state: &'a State<'d>,
    pending: bool,
    next: Cell<Option<Item>>,
}

impl<'a, 'd> Producer<'a, 'd> {
    pub fn new(state: &'a State<'d>, pending: bool, value: u8) -> Self {
        Self {
            state,
            pending,
            next: Cell::new(Some(Ok(value))),
        }
    }

    pub fn update(&self, value: Item) {
        self.observe();
        self.next.set(Some(value));
    }

    fn observe(&self) {
        let address = NonNull::from(self).cast();
        if let Some(previous) = self.state.address.replace(Some(address)) {
            assert_eq!(
                previous, address,
                "stream remains pinned through retirement"
            );
        }
    }
}

impl<'d> Stream<'d> for Producer<'_, 'd> {
    type Item = Item;

    fn poll_next(call: PollCall<'_, '_, 'd, Self>) -> Poll<Option<Self::Item>> {
        let (stream, context) = call.into_parts();
        stream.observe();
        let this = stream.project();
        this.state.polls.set(this.state.polls.get() + 1);
        let wake = context.waker();
        if let Some(previous) = this.state.wake.replace(Some(wake)) {
            assert!(previous.completion() == wake.completion());
        }
        if *this.pending {
            *this.pending = false;
            Poll::Pending
        } else {
            let item = this.next.take();
            if item.is_some() {
                let _ = context.try_continue();
            }
            Poll::Ready(item)
        }
    }
}

#[pin_project::pinned_drop]
impl PinnedDrop for Producer<'_, '_> {
    fn drop(self: Pin<&mut Self>) {
        self.observe();
        self.state.drops.set(self.state.drops.get() + 1);
    }
}

#[pin_project::pin_project(project = MixedProjection)]
pub enum Mixed<'a, 'd> {
    Fixed(#[pin] Option<Ready<()>>),
    Stream(#[pin] Sum<Leaf<Child<Producer<'a, 'd>, bool>>>),
}

impl<'a, 'd> Mixed<'a, 'd> {
    pub fn stream(state: &'a State<'d>, pending: bool, value: u8) -> Self {
        Self::Stream(Sum::new::<()>(Child {
            child: Producer::new(state, pending, value),
            metadata: false,
        }))
    }

    pub fn step(
        selected: entry::Item<'_, '_, 'd, Self, u8, Tasks>,
        driver: &mut driver::Local<'d>,
    ) -> (u8, Poll<ControlFlow<Done, Item>>) {
        let (mut state, mut context, permit) = selected.into_parts(driver);
        let admit = context.admitted(permit);
        let result = match state.parts_mut().0.value().project() {
            MixedProjection::Fixed(fiber) => admit
                .poll_slot(fiber)
                .map(|()| ControlFlow::Break(Done::Fixed)),
            MixedProjection::Stream(stream) => {
                let Some(mut selected) = stream.select() else {
                    unreachable!("stream")
                };
                if selected.value().metadata {
                    Poll::Pending
                } else {
                    admit.advance(selected).map(|step| match step {
                        ControlFlow::Continue((item, mut selected)) => {
                            *selected.value().metadata_mut() = true;
                            ControlFlow::Continue(item)
                        }
                        ControlFlow::Break(_) => ControlFlow::Break(Done::Stream),
                    })
                }
            }
        };
        let requeue = context.into_requeue();
        let state = state.into_parts().0;
        let target = match &result {
            Poll::Ready(ControlFlow::Break(_)) => state.discard(),
            Poll::Pending if requeue == context::Requeue::Requested => *state.enqueue().target(),
            _ => *state.idle().target(),
        };
        (target, result)
    }

    pub fn resume(entry: Option<entry::Record<'_, 'd, Self, u8, Tasks>>) -> ControlFlow<()> {
        let Some(mut entry) = entry else {
            return ControlFlow::Break(());
        };
        let MixedProjection::Stream(stream) = entry.value().project() else {
            return ControlFlow::Break(());
        };
        let Some(mut selected) = stream.select() else {
            unreachable!("stream")
        };
        if !mem::take(selected.value().metadata_mut()) {
            return ControlFlow::Break(());
        }
        entry.wake();
        ControlFlow::Continue(())
    }
}
