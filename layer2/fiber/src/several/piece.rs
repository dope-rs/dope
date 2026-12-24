use crate::{ask::part, time};
use std::pin;

/// one of several operations, with its answer until all are done
#[pin_project::pin_project]
pub(crate) struct Piece<F: part::Try> {
    #[pin]
    op: Option<F>,
    done: Option<F::Part>,
}

impl<F: part::Try> Piece<F> {
    pub(super) const fn new(op: F) -> Self {
        Self {
            op: Some(op),
            done: None,
        }
    }

    pub(super) fn step(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
    ) -> Result<Option<F::Part>, F::Bad> {
        use std::task::Poll;
        let mut this = self.project();
        if this.done.is_some() {
            return Ok(this.done.take());
        }
        let Some(mut op) = this.op.as_mut().as_pin_mut() else {
            return Ok(None);
        };
        let Poll::Ready(value) = op.as_mut().step(turn) else {
            return Ok(None);
        };
        if !F::NAMED || !op.is_kept() {
            this.op.set(None);
        }
        value.map(Some)
    }

    pub(super) fn late(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
    ) -> time::Late<F::Bad> {
        let this = self.project();
        match this.op.as_pin_mut().map(|op| op.late(turn)) {
            None => time::Late::Unsent,
            Some(time::Late::Unsent) if this.done.is_some() => time::Late::Sent,
            Some(late) => late,
        }
    }

    pub(super) fn is_kept(&self) -> bool {
        self.op.as_ref().is_some_and(F::is_kept)
    }

    pub(super) const fn is_done(&self) -> bool {
        self.done.is_some()
    }

    pub(super) fn keep(self: pin::Pin<&mut Self>, part: Option<F::Part>) {
        *self.project().done = part;
    }

    pub(super) fn take(self: pin::Pin<&mut Self>) -> Option<F::Part> {
        self.project().done.take()
    }
}
