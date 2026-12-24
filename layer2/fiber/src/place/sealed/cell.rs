use crate::{place, sealed::number};
use std::{cell, marker, mem, pin, task};

#[repr(C, align(16))]
pub struct Cell<'m, M: place::Make + 'm, const N: usize> {
    bytes: cell::UnsafeCell<[mem::MaybeUninit<u8>; N]>,
    runs: Option<number::Number>,
    pin: marker::PhantomPinned,
    life: marker::PhantomData<*mut &'m ()>,
    made: marker::PhantomData<fn(M) -> M>,
}

impl<'m, M: place::Make + 'm, const N: usize> Default for Cell<'m, M, N> {
    fn default() -> Self {
        Self {
            bytes: cell::UnsafeCell::new([mem::MaybeUninit::uninit(); N]),
            runs: None,
            pin: marker::PhantomPinned,
            life: marker::PhantomData,
            made: marker::PhantomData,
        }
    }
}

impl<'m, M: place::Make + 'm, const N: usize> Cell<'m, M, N> {
    pub(crate) const fn is_blank(&self) -> bool {
        self.runs.is_none()
    }

    /// makes the fiber, `poll` starts it
    pub fn begin(self: pin::Pin<&mut Self>, input: M::Input) {
        self.own().lay(input);
    }

    /// makes the fiber and polls it once
    pub fn first<S: place::Show<M>>(
        self: pin::Pin<&mut Self>,
        input: M::Input,
        turn: &mut crate::Turn<'_>,
        show: S,
    ) -> task::Poll<S::Out> {
        let own = self.own();
        let id = own.lay(input);
        own.run(id, turn, show)
    }

    fn lay(&mut self, input: M::Input) -> number::Number {
        if self.runs.is_some() {
            self.end();
        }
        let id = number::Number::of(&self.runs);
        let fiber = M::make::<'m>(input, id.frame());
        let slot = self.typed(M::make::<'m>);
        // SAFETY: blank bytes sized and aligned for this fiber by `typed`
        unsafe { slot.write(fiber) }
        self.runs = Some(id);
        id
    }

    fn own(self: pin::Pin<&mut Self>) -> &mut Self {
        // SAFETY: a fiber stays where it was begun until `end` drops it there, nothing else is pinned
        unsafe { self.get_unchecked_mut() }
    }

    fn typed<'l, I, F>(&self, _: impl Fn(I, &'l mut crate::Frame) -> F) -> *mut F {
        const {
            assert!(size_of::<F>() == N, "the size is `Make::SIZE`");
            assert!(align_of::<F>() <= 16);
        }
        self.bytes.get().cast()
    }

    pub fn poll<S: place::Show<M>>(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
        show: S,
    ) -> task::Poll<S::Out> {
        let own = self.own();
        let Some(id) = own.runs else {
            use crate::sealed::held::over;
            over()
        };
        own.run(id, turn, show)
    }

    /// `id` is that of the fiber from `lay`
    fn run<S: place::Show<M>>(
        &mut self,
        id: number::Number,
        turn: &mut crate::Turn<'_>,
        show: S,
    ) -> task::Poll<S::Out> {
        use crate::sealed::held::Held;
        let slot = self.typed(M::make::<'m>);
        // SAFETY: the running fiber at its pinned address with no other loan of it
        let fiber = unsafe { pin::Pin::new_unchecked(&mut *slot) };
        match Held::run(fiber, id, turn) {
            task::Poll::Pending => task::Poll::Pending,
            task::Poll::Ready(reply) => task::Poll::Ready(self.over(reply, show, turn)),
        }
    }

    #[inline(never)]
    fn over<'l, S: place::Show<M>>(
        &mut self,
        reply: M::Output<'l>,
        show: S,
        turn: &mut crate::Turn<'_>,
    ) -> S::Out
    where
        M: 'l,
    {
        self.end();
        show.show(reply, turn)
    }

    fn end(&mut self) {
        self.runs = None;
        let slot = self.typed(M::make::<'m>);
        // SAFETY: the one drop of a fiber whose cell no longer says that it runs
        unsafe { slot.drop_in_place() }
    }
}

impl<'m, M: place::Make + 'm, const N: usize> Drop for Cell<'m, M, N> {
    fn drop(&mut self) {
        if self.runs.is_some() {
            self.end();
        }
    }
}
