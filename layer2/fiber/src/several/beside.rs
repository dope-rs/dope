use crate::{several, time};
use std::{pin, task};

/// `op` while the group has a free place, else one of the group
#[pin_project::pin_project]
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Beside<'a, F, O, const N: usize> {
    pub(super) group: Option<pin::Pin<&'a mut several::Group<F, N>>>,
    #[pin]
    pub(super) op: O,
}

impl<'a, F: crate::Op, O: crate::Op, const N: usize> crate::Op for Beside<'a, F, O, N> {
    type Output = several::Either<(O::Output, several::Vacant<'a, F>), F::Output>;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        let this = self.project();
        let Some(mut group) = this.group.take() else {
            use crate::sealed::held::over;
            over()
        };
        if group.len() < N
            && let task::Poll::Ready(value) = this.op.poll(turn)
        {
            let Some(place) = group.vacant() else {
                use dope_sys::kernel::raw::Native;
                Native::invalid(format_args!("group of {N}"))
            };
            return task::Poll::Ready(several::Either::Left((value, place)));
        }
        if let task::Poll::Ready(Some(out)) = pin::Pin::new(&mut group.as_mut().next()).poll(turn) {
            return task::Poll::Ready(several::Either::Right(out));
        }
        *this.group = Some(group);
        task::Poll::Pending
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> time::Late<Self::Output> {
        self.project().op.late(turn).mute()
    }

    fn is_kept(&self) -> bool {
        self.op.is_kept()
    }
}
