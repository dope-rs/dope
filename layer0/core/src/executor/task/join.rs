use core::{marker, task};

use crate::{executor::task as abi, executor::task::context, executor::task::storage::slots};

#[pin_project::pin_project]
#[must_use = "a fiber does nothing unless it is driven"]
pub struct Join<'d, L, R>
where
    L: abi::Fiber<'d>,
    R: abi::Fiber<'d>,
{
    #[pin]
    left: slots::Task<L, L::Output>,
    #[pin]
    right: slots::Task<R, R::Output>,
    next: abi::Side,
    driver: marker::PhantomData<fn(&'d ()) -> &'d ()>,
}

impl<'d, L, R> Join<'d, L, R>
where
    L: abi::Fiber<'d>,
    R: abi::Fiber<'d>,
{
    pub fn new(left: L, right: R) -> Self {
        Self {
            left: slots::Task::new(left),
            right: slots::Task::new(right),
            next: abi::Side::Left,
            driver: marker::PhantomData,
        }
    }
}

impl<'d, L, R> abi::Fiber<'d> for Join<'d, L, R>
where
    L: abi::Fiber<'d>,
    R: abi::Fiber<'d>,
{
    type Output = (L::Output, R::Output);

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let side = *this.next;
        *this.next = side.other();
        let mut first = true;
        let (left, right) = match side {
            abi::Side::Left => (
                this.left.poll(&mut *cx, &mut first),
                this.right.poll(cx, &mut first),
            ),
            abi::Side::Right => {
                let right = this.right.poll(&mut *cx, &mut first);
                (this.left.poll(cx, &mut first), right)
            }
        };
        let (Some(left), Some(right)) = (left, right) else {
            return task::Poll::Pending;
        };
        task::Poll::Ready((left.take(), right.take()))
    }
}
