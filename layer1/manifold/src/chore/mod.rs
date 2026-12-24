use crate::{keep, worker};
use dope::{queue, timer, wake};
use dope_sys::ring;
use std::{convert, marker, ops};

mod sealed;

pub(crate) use sealed::Sealed;

pub trait Chore<'d>: Sized {
    type Host;
    type Work: keep::Keep<'d, Self::Host>;
    type Out;

    fn turn(
        &mut self,
        work: &mut Self::Work,
        host: &mut Self::Host,
        now: timer::Tick,
        wake: wake::Wake<'d>,
    ) -> ops::ControlFlow<Self::Out, timer::Due>;
}

struct Work<W>(W);

impl<W> Work<W> {
    fn new<'d, H>(host: &mut H) -> Self
    where
        W: keep::Keep<'d, H>,
    {
        use crate::keep::Setup;
        Self(W::make(host, &mut Setup::new()))
    }

    fn turn<'d, C: Chore<'d, Work = W>>(
        &mut self,
        chore: &mut C,
        host: &mut C::Host,
        now: timer::Tick,
        bell: &'d wake::Bell,
        (base, row): (wake::At, u32),
    ) -> ops::ControlFlow<C::Out, timer::Due>
    where
        W: keep::Keep<'d, C::Host>,
    {
        let bells = base.rows(W::BITS);
        for part in bell.heard(bells, row) {
            self.0.rung(part, host);
        }
        let turn = chore.turn(&mut self.0, host, now, bell.wake(bells.at(row)));
        use crate::{conn::Ranks, io::Pass};
        let pass = Pass {
            now,
            bell,
            bells,
            purse: Ranks::NONE,
        };
        self.0.settle(host, &(&pass).into());
        if turn.is_break() {
            self.0.quit(host);
        }
        turn
    }
}

pub struct Chores<'d, C: Chore<'d>> {
    chore: C,
    work: Work<C::Work>,
    due: timer::Due,
}

impl<'d, C: Chore<'d>> Chores<'d, C> {
    const PARTS: u32 = <C::Work as keep::Kept<'d, C::Host>>::BITS;

    pub fn new(chore: C, host: &mut C::Host) -> Self {
        Self {
            chore,
            work: Work::new(host),
            due: timer::Due::PAST,
        }
    }

    fn turn(
        &mut self,
        now: timer::Tick,
        host: &mut C::Host,
        bell: &'d wake::Bell,
        base: wake::At,
    ) -> ops::ControlFlow<C::Out> {
        let at = (base, 0);
        self.due = self.work.turn(&mut self.chore, host, now, bell, at)?;
        ops::ControlFlow::Continue(())
    }
}

pub trait Front<'d>: Sealed + worker::Wide {
    type Host;
    type Out;

    fn wake(&self, bell: wake::Wake<'d>);
    fn run(
        &mut self,
        now: timer::Tick,
        host: &mut Self::Host,
        bell: &'d wake::Bell,
        base: wake::At,
    ) -> ops::ControlFlow<Self::Out>;
    fn rest(&self) -> timer::Due;
}

impl<'d, C: Chore<'d>> Sealed for Chores<'d, C> {}

impl<'d, C: Chore<'d>> Front<'d> for Chores<'d, C> {
    type Host = C::Host;
    type Out = C::Out;

    fn wake(&self, bell: wake::Wake<'d>) {
        bell.wake();
    }

    fn run(
        &mut self,
        now: timer::Tick,
        host: &mut C::Host,
        bell: &'d wake::Bell,
        base: wake::At,
    ) -> ops::ControlFlow<C::Out> {
        let is_rung = bell.within(base.rows(Self::PARTS), 0..1).is_ok();
        if !is_rung && !self.due.is_past(now) {
            return ops::ControlFlow::Continue(());
        }
        self.turn(now, host, bell, base)
    }

    fn rest(&self) -> timer::Due {
        self.due
    }
}

pub struct Idle<H>(marker::PhantomData<fn(&mut H)>);

impl<H> Idle<H> {
    pub const NEW: Self = Self(marker::PhantomData);
}

impl<H> Sealed for Idle<H> {}

impl<'d, H> Front<'d> for Idle<H> {
    type Host = H;
    type Out = convert::Infallible;

    fn wake(&self, _: wake::Wake<'d>) {}

    fn run(
        &mut self,
        _: timer::Tick,
        _: &mut H,
        _: &'d wake::Bell,
        _: wake::At,
    ) -> ops::ControlFlow<Self::Out> {
        ops::ControlFlow::Continue(())
    }

    fn rest(&self) -> timer::Due {
        timer::Due::NONE
    }
}

impl<H> worker::Wide for Idle<H> {
    type Own = Self;
}

impl<H, N: worker::Nat> worker::Kinds<'_, N> for Idle<H> {
    type Host = H;
}

impl<'d, C: Chore<'d>> worker::Wide for Chores<'d, C> {
    type Own = Self;
    const BELLS: wake::Size = wake::Size::of(1, Self::PARTS);
}

impl<'d, C: Chore<'d, Out = convert::Infallible>, N: worker::Nat> worker::Kinds<'d, N>
    for Chores<'d, C>
{
    type Host = C::Host;

    fn wake<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut C::Host,
        _: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        if bell.within(N::BELL.rows(Self::PARTS), 0..1).is_ok() {
            let ops::ControlFlow::Continue(()) = self.turn(now, host, bell, N::BELL);
        }
    }

    fn sweep<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut C::Host,
        _: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        if self.due.is_past(now) {
            let ops::ControlFlow::Continue(()) = self.turn(now, host, bell, N::BELL);
        }
    }

    fn rest(&mut self, _: timer::Tick, _: &mut C::Host) -> timer::Due {
        self.due
    }
}

pub struct Team<'d, C: Chore<'d>, const MOST: usize> {
    rows: Box<[(C, Work<C::Work>)]>,
    dues: crate::Sweep<Box<[timer::Due]>>,
    first: bool,
}

impl<'d, C: Chore<'d>, const MOST: usize> worker::Wide for Team<'d, C, MOST> {
    type Own = Self;
    const BELLS: wake::Size = {
        assert!(MOST <= u32::MAX as usize);
        wake::Size::of(MOST as u32, Chores::<'d, C>::PARTS)
    };
}

impl<'d, C: Chore<'d, Out = convert::Infallible>, const MOST: usize> Team<'d, C, MOST> {
    pub fn new(chores: impl IntoIterator<Item = C>, host: &mut C::Host) -> Self {
        let rows: Box<[_]> = chores
            .into_iter()
            .enumerate()
            .map(|(at, chore)| {
                if at >= MOST {
                    use dope_sys::kernel::raw::Native;
                    Native::invalid(format_args!("team exceeds {MOST}"));
                }
                (chore, Work::new(host))
            })
            .collect();
        let dues = crate::Sweep::new(vec![timer::Due::NONE; rows.len()].into_boxed_slice());
        Self {
            rows,
            dues,
            first: true,
        }
    }

    fn turn(
        &mut self,
        row: u32,
        now: timer::Tick,
        host: &mut C::Host,
        bell: &'d wake::Bell,
        base: wake::At,
    ) {
        let (chore, work) = &mut self.rows[row as usize];
        let ops::ControlFlow::Continue(due) = work.turn(chore, host, now, bell, (base, row));
        self.dues.set(row as usize, due);
    }
}

impl<'d, C: Chore<'d, Out = convert::Infallible>, N: worker::Nat, const MOST: usize>
    worker::Kinds<'d, N> for Team<'d, C, MOST>
{
    type Host = C::Host;

    fn wake<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut C::Host,
        _: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        let bells = N::BELL.rows(Chores::<'d, C>::PARTS);
        let mut rows = 0..self.rows.len() as u32;
        if self.first {
            self.first = false;
            for row in rows {
                let _ = bell.within(bells, row..row + 1);
                self.turn(row, now, host, bell, N::BELL);
            }
            return;
        }
        while !rows.is_empty()
            && let Ok(row) = bell.within(bells, rows.clone())
        {
            rows.start = row + 1;
            self.turn(row, now, host, bell, N::BELL);
        }
    }

    fn sweep<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut C::Host,
        _: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        while let Some(row) = self.dues.late(now) {
            self.turn(row as u32, now, host, bell, N::BELL);
        }
    }

    fn rest(&mut self, _: timer::Tick, _: &mut C::Host) -> timer::Due {
        self.dues.look()
    }
}
