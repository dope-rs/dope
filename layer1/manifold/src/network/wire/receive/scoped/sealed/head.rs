use std::{marker::PhantomData, ops::ControlFlow};

use o3::buffer::{
    self, hold, resident,
    storage::{self, provided},
    write::consume::scope::Error,
};

use crate::network::wire::{
    self,
    receive::{Billed, Chunk, Cursor as _, mode::Disabled, scoped::Pending},
};

type Input<'w, 'd, W, P> = Billed<'w, 'd, W, provided::raw::Paid<P>>;

/// An exclusive loan of one admitted, contiguous head.
pub struct Head<'s, 'w, 'd: 'w, W: wire::Spec + 'w, P: resident::Payer + 'w> {
    head: hold::raw::Selected<'s, Input<'w, 'd, W, P>>,
    budget: &'s resident::Budget<'d, P>,
    pending: Pending<'s>,
}

impl<'s, 'w, 'd, W: wire::Spec + 'w, P: resident::Payer + 'w> Head<'s, 'w, 'd, W, P> {
    pub fn try_new(
        chunk: &'s mut Chunk<'w, 'd, W, provided::raw::Paid<P>, Disabled>,
        budget: &'s resident::Budget<'d, P>,
    ) -> Result<Option<Self>, Error> {
        Ok(chunk.inner.0.select()?.map(|head| Self {
            head,
            budget,
            pending: Pending(PhantomData),
        }))
    }

    pub fn input(&self) -> &Input<'w, 'd, W, P> {
        self.head.source()
    }

    pub fn view(&self) -> storage::NonEmpty<buffer::View<'_, Input<'w, 'd, W, P>>> {
        self.head.view()
    }

    pub const fn budget(&self) -> &'s resident::Budget<'d, P> {
        self.budget
    }

    pub fn defer(self) -> Pending<'s> {
        self.pending
    }

    pub fn settle(next: Option<Self>) -> Result<(), Pending<'s>> {
        next.map_or(Ok(()), |head| Err(head.defer()))
    }

    pub fn finish(self) -> Result<Option<Self>, Error> {
        let head = self.head.into_inner().successor()?;
        Ok(head.map(|head| Self { head, ..self }))
    }

    pub fn consume_max(self, count: usize) -> Result<Option<Self>, Error> {
        let head = match self.head.consume_max(count) {
            ControlFlow::Continue(head) => Some(head),
            ControlFlow::Break(source) => source.successor()?,
        };
        Ok(head.map(|head| Self { head, ..self }))
    }
}
