use dope::{
    core::io::transfer::{self, Len},
    manifold::network::wire::receive,
};
use o3::buffer::{
    self, hold,
    storage::{Shared, provided},
    write::consume::{self, Consume, scope},
};
use std::marker::PhantomData;

pub mod accept;
pub mod fair;
pub mod rounds;

pub struct Cursor<S, G = (), A = provided::raw::Open> {
    guard: G,
    view: S,
    bill: PhantomData<A>,
}

impl<S, G, A> Cursor<S, G, A> {
    fn new(view: S, guard: G) -> Self {
        Self {
            guard,
            view,
            bill: PhantomData,
        }
    }
}

impl<'w, 'd: 'w> receive::Source<'w, 'd> for Cursor<Shared> {
    type Billed<A: provided::raw::Bill + 'w> = Cursor<Shared, (), A>;

    fn bill<A: provided::raw::Bill + 'w, G>(self, guard: G) -> (Self::Billed<A>, G) {
        (Cursor::new(self.view, ()), guard)
    }
}

impl<A> transfer::Length for Cursor<Shared, (), A> {
    fn len(&self) -> Len {
        Len::prefix(self.view.len(), Len::MAX)
    }
}

impl<'d, S: Consume + buffer::raw::Consume, G, A> receive::Cursor<'d> for Cursor<S, G, A> where
    Self: transfer::Length
{
}

impl<S, G, A> buffer::Residency for Cursor<S, G, A> {
    fn resident(&self) -> usize {
        0
    }
}

unsafe impl<'d, S: buffer::raw::Consume, G, A: provided::raw::Bill> hold::raw::Retain<'d>
    for Cursor<S, G, A>
{
    type Payer = A::Payer;
}

impl<S: AsRef<[u8]>, G, A> AsRef<[u8]> for Cursor<S, G, A> {
    fn as_ref(&self) -> &[u8] {
        self.view.as_ref()
    }
}

unsafe impl<S: buffer::raw::Consume, G, A> buffer::raw::Consume for Cursor<S, G, A> {
    fn consume<const MAX: u32>(prefix: buffer::raw::Input<&mut Self, scope::Prefix<MAX>>) {
        let (owner, end) = prefix.into_parts();
        S::consume(unsafe { buffer::raw::Input::from_parts(&mut owner.view, end) });
    }
}

impl<S: Consume, G, A> Consume for Cursor<S, G, A> {
    fn remaining(&self) -> usize {
        self.view.remaining()
    }

    fn try_consume(&mut self, amount: usize) -> Result<(), consume::Error> {
        self.view.try_consume(amount)
    }

    fn consume_max(&mut self, max: usize) -> usize {
        self.view.consume_max(max)
    }
}
