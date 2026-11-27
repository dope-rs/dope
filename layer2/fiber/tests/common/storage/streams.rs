use std::{cell::Cell, ops::ControlFlow, pin::Pin, ptr::NonNull, task::Poll};

use dope_fiber::{
    abi,
    context::{PollCall, raw::Live, wake::Waker},
    task::storage::fixed::schedule,
};

#[derive(Debug, Eq, PartialEq)]
pub struct Failure(pub u8);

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
    next: Option<Result<u8, Failure>>,
}

impl<'a, 'd> Producer<'a, 'd> {
    pub fn new(state: &'a State<'d>, pending: bool, value: u8) -> Self {
        Self {
            state,
            pending,
            next: Some(Ok(value)),
        }
    }

    pub fn update(self: Pin<&mut Self>, value: Result<u8, Failure>) {
        self.as_ref().observe();
        *self.project().next = Some(value);
    }

    fn observe(self: Pin<&Self>) {
        let address = NonNull::from(self.get_ref()).cast();
        if let Some(previous) = self.state.address.replace(Some(address)) {
            assert_eq!(
                previous, address,
                "stream remains pinned through retirement"
            );
        }
    }
}

impl<'d> abi::Stream<'d> for Producer<'_, 'd> {
    type Item = Result<u8, Failure>;

    fn poll_next(call: PollCall<'_, '_, 'd, Self>) -> Poll<Option<Self::Item>> {
        let (stream, context) = call.into_parts();
        stream.as_ref().observe();
        let this = stream.project();
        this.state.polls.set(this.state.polls.get() + 1);
        let wake = context.as_ref().waker();
        if let Some(previous) = this.state.wake.replace(Some(wake)) {
            assert!(previous.completion() == wake.completion());
        }
        if *this.pending {
            *this.pending = false;
            Poll::Pending
        } else {
            let item = this.next.take();
            if item.is_some() {
                let _ = context.as_ref().try_continue();
            }
            Poll::Ready(item)
        }
    }
}

#[pin_project::pinned_drop]
impl PinnedDrop for Producer<'_, '_> {
    fn drop(self: Pin<&mut Self>) {
        self.as_ref().observe();
        self.state.drops.set(self.state.drops.get() + 1);
    }
}

#[pin_project::pin_project(project = MixedProjection)]
pub enum Mixed<'a, 'd> {
    Fixed(#[pin] abi::Ready<()>),
    Stream {
        #[pin]
        producer: Producer<'a, 'd>,
        held: bool,
    },
    End,
}

impl<'a, 'd> Mixed<'a, 'd> {
    pub fn step<'plane, 'turn, T: Copy, Source: 'plane>(
        selected: schedule::selected::Item<'plane, 'turn, 'd, Self, T, Source>,
        driver: &mut dope::core::driver::Local<'d>,
    ) -> (
        (T, Poll<ControlFlow<Option<()>, Result<u8, Failure>>>),
        dope::core::driver::schedule::app::step::Receipt<'turn, 'd>,
    ) {
        let (mut state, context, permit) = selected.into_parts(driver);
        let (result, requeue, receipt) = {
            let mut context = std::pin::pin!(context);
            let (admit, receipt) = context.as_mut().admitted(permit);
            let mut this = state.parts_mut().0.value();
            let result = match this.as_mut().project() {
                MixedProjection::Fixed(fiber) => {
                    // SAFETY: Ready replaces this child before its owner can poll again.
                    match unsafe { Live::new(fiber) }.admitted(admit) {
                        Poll::Pending => Poll::Pending,
                        Poll::Ready(()) => {
                            this.set(Mixed::End);
                            Poll::Ready(ControlFlow::Break(Some(())))
                        }
                    }
                }
                MixedProjection::Stream { producer, held } => {
                    if *held {
                        Poll::Pending
                    } else {
                        // SAFETY: held gates items; EOF replaces the pinned child.
                        match unsafe { Live::new(producer) }.admitted_next(admit) {
                            Poll::Pending => Poll::Pending,
                            Poll::Ready(Some(item)) => {
                                *held = true;
                                Poll::Ready(ControlFlow::Continue(item))
                            }
                            Poll::Ready(None) => {
                                this.set(Mixed::End);
                                Poll::Ready(ControlFlow::Break(None))
                            }
                        }
                    }
                }
                MixedProjection::End => Poll::Ready(ControlFlow::Break(None)),
            };
            let requeue = context.as_ref().get_ref().take_requeue();
            (result, requeue, receipt)
        };
        let state = state.into_parts().0;
        let target = match &result {
            Poll::Ready(ControlFlow::Break(_)) => state.discard(),
            Poll::Pending if requeue => *state.enqueue().target(),
            _ => *state.idle().target(),
        };
        ((target, result), receipt)
    }
}

impl Mixed<'_, '_> {
    pub fn resume<T: Copy, Source>(
        entry: Option<schedule::Entry<'_, '_, Self, T, Source>>,
    ) -> bool {
        let Some(mut entry) = entry else { return false };
        let MixedProjection::Stream { held, .. } = entry.value().project() else {
            return false;
        };
        if !*held {
            return false;
        }
        *held = false;
        entry.wake();
        true
    }
}
