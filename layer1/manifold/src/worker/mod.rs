use crate::{chore, log};
use dope::{native, queue, timer, wake};
use dope_sys::{kernel, ring};
use std::{error, fmt, marker, ops, os::fd};

pub mod alarm;
pub mod tcp;

/// what a kind needs of its worker, known at compile time
pub trait Wide {
    /// the same kind at `Zero`
    type Own: Wide;
    /// most completions handled in one pass
    const LAND: u32 = u32::MAX;
    /// whether it must see every completion of a pass; `LAND` is then unbounded
    const WHOLE: bool = false;
    /// completion lanes it uses
    const WIDTH: u8 = 0;
    const BELLS: wake::Size = wake::Size::NONE;
    /// file slots it cannot do without
    const NEED: u32 = 0;
    /// further file slots, as many as there are
    const MORE: u32 = 0;
}

/// file slots beside the kinds: the one of `watch`, and the one `limit::Table` adds
const OWN: u32 = 2;

/// a ring holds at most 1048576 files
pub(crate) const fn more(need: u32, more: u32) -> u32 {
    assert!(need + more + OWN <= 1 << 20);
    more
}

pub trait Nat {
    const N: u8;
    const BELL: wake::At;
}

pub enum Zero {}

pub struct Plus<N, A>(marker::PhantomData<(N, A)>);

pub type After<N, A> = Plus<N, <A as Wide>::Own>;

impl Nat for Zero {
    const N: u8 = 0;
    const BELL: wake::At = wake::At::FIRST;
}

impl<N: Nat, A: Wide> Nat for Plus<N, A> {
    const N: u8 = N::N + A::WIDTH;
    const BELL: wake::At = N::BELL.after(A::BELLS);
}

pub(crate) type Batch<'q, 'd, K> = queue::Batch<'q, 'd, queue::Three, K>;

pub(crate) type Other<'q, 'd> = queue::Event<'q, 'd, queue::Three>;

/// why a kind stopped landing completions
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Run {
    /// the next completion is not its own
    None,
    Some,
    /// its answers must be submitted first
    Full,
    Dry,
}

pub trait Host {
    type Log: log::Log;
}

impl Host for () {
    type Log = ();
}

pub trait Kinds<'d, N: Nat>: Wide {
    type Host;

    fn land<K: ring::raw::Kernel>(
        &mut self,
        _: &mut Batch<'_, 'd, K>,
        _: timer::Tick,
        _: &mut Self::Host,
        _: &'d wake::Bell,
    ) -> Run {
        Run::None
    }

    fn wake<K: ring::raw::Kernel>(
        &mut self,
        _: timer::Tick,
        _: &mut Self::Host,
        _: &mut queue::Ring<'d, K>,
        _: &'d wake::Bell,
    ) {
    }
    fn sweep<K: ring::raw::Kernel>(
        &mut self,
        _: timer::Tick,
        _: &mut Self::Host,
        _: &mut queue::Ring<'d, K>,
        _: &'d wake::Bell,
    ) {
    }
    fn call<K: ring::raw::Kernel>(
        &mut self,
        _: timer::Tick,
        _: &mut Self::Host,
        _: &mut queue::Ring<'d, K>,
        _: &'d wake::Bell,
    ) {
    }
    fn admit<K: ring::raw::Kernel>(
        &mut self,
        _: timer::Tick,
        _: &mut Self::Host,
        _: &mut queue::Ring<'d, K>,
        _: &'d wake::Bell,
    ) {
    }

    /// when it needs the next pass even without a completion
    fn rest(&mut self, _: timer::Tick, _: &mut Self::Host) -> timer::Due {
        timer::Due::NONE
    }

    fn tell(&mut self, _: &'d wake::Bell) {}

    fn handed(&mut self, _: &queue::Handed<'_, 'd>) {}
}

impl<K: Wide> Wide for Option<K> {
    type Own = K::Own;
    const WIDTH: u8 = K::WIDTH;
    const BELLS: wake::Size = K::BELLS;
    const LAND: u32 = K::LAND;
    const WHOLE: bool = K::WHOLE;
    const NEED: u32 = K::NEED;
    const MORE: u32 = K::MORE;
}

impl<'d, N: Nat, A: Kinds<'d, N>> Kinds<'d, N> for Option<A> {
    type Host = A::Host;

    #[inline(always)]
    fn land<K: ring::raw::Kernel>(
        &mut self,
        batch: &mut Batch<'_, 'd, K>,
        now: timer::Tick,
        host: &mut A::Host,
        bell: &'d wake::Bell,
    ) -> Run {
        match self {
            Some(kind) => kind.land(batch, now, host, bell),
            None => Run::None,
        }
    }

    fn wake<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut A::Host,
        ring: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        if let Some(kind) = self {
            kind.wake(now, host, ring, bell);
        }
    }

    fn sweep<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut A::Host,
        ring: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        if let Some(kind) = self {
            kind.sweep(now, host, ring, bell);
        }
    }

    fn call<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut A::Host,
        ring: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        if let Some(kind) = self {
            kind.call(now, host, ring, bell);
        }
    }

    fn admit<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut A::Host,
        ring: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        if let Some(kind) = self {
            kind.admit(now, host, ring, bell);
        }
    }

    fn rest(&mut self, now: timer::Tick, host: &mut A::Host) -> timer::Due {
        match self {
            Some(kind) => kind.rest(now, host),
            None => timer::Due::NONE,
        }
    }

    fn tell(&mut self, bell: &'d wake::Bell) {
        if let Some(kind) = self {
            kind.tell(bell);
        }
    }

    fn handed(&mut self, handed: &queue::Handed<'_, 'd>) {
        if let Some(kind) = self {
            kind.handed(handed);
        }
    }
}

impl Wide for () {
    type Own = Self;
}

impl<N: Nat> Kinds<'_, N> for () {
    type Host = ();
}

impl<A: Wide, B: Wide> Wide for (A, B) {
    type Own = (A::Own, B::Own);
    const LAND: u32 = if A::LAND < B::LAND { A::LAND } else { B::LAND };
    const WHOLE: bool = A::WHOLE || B::WHOLE;
    const WIDTH: u8 = A::WIDTH + B::WIDTH;
    const BELLS: wake::Size = A::BELLS.and(B::BELLS);
    const NEED: u32 = A::NEED + B::NEED;
    const MORE: u32 = more(Self::NEED, A::MORE + B::MORE);
}

impl<'d, N, A, B> Kinds<'d, N> for (A, B)
where
    N: Nat,
    A: Kinds<'d, N>,
    B: Kinds<'d, After<N, A>, Host = A::Host>,
{
    type Host = A::Host;

    #[inline(always)]
    fn land<K: ring::raw::Kernel>(
        &mut self,
        batch: &mut Batch<'_, 'd, K>,
        now: timer::Tick,
        host: &mut A::Host,
        bell: &'d wake::Bell,
    ) -> Run {
        match self.0.land(batch, now, host, bell) {
            Run::None => self.1.land(batch, now, host, bell),
            run => run,
        }
    }

    fn wake<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut A::Host,
        ring: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        self.0.wake(now, host, ring, bell);
        self.1.wake(now, host, ring, bell);
    }

    fn sweep<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut A::Host,
        ring: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        self.0.sweep(now, host, ring, bell);
        self.1.sweep(now, host, ring, bell);
    }

    fn call<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut A::Host,
        ring: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        self.0.call(now, host, ring, bell);
        self.1.call(now, host, ring, bell);
    }

    fn admit<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut A::Host,
        ring: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        self.0.admit(now, host, ring, bell);
        self.1.admit(now, host, ring, bell);
    }

    fn rest(&mut self, now: timer::Tick, host: &mut A::Host) -> timer::Due {
        self.0.rest(now, host).min(self.1.rest(now, host))
    }

    fn tell(&mut self, bell: &'d wake::Bell) {
        self.0.tell(bell);
        self.1.tell(bell);
    }

    fn handed(&mut self, handed: &queue::Handed<'_, 'd>) {
        self.0.handed(handed);
        self.1.handed(handed);
    }
}

const STOP: u8 = 254;

/// the worker was stopped before its work was done
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Stopped;

impl fmt::Display for Stopped {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the program was told to stop")
    }
}

impl error::Error for Stopped {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Watch {
    Files,
    Entries,
    Install(kernel::Error),
}

impl fmt::Display for Watch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Files => f.write_str("the ring has no file slot left"),
            Self::Entries => f.write_str("the ring has no entry left"),
            Self::Install(cause) => cause.fmt(f),
        }
    }
}

impl error::Error for Watch {}

pub struct Worker<'r, 'd, T: Kinds<'d, Zero>, K: ring::raw::Kernel = native::Engine> {
    pub ring: &'r mut queue::Ring<'d, K>,
    pub bell: &'d wake::Bell,
    pub kinds: T,
    pub host: T::Host,
}

impl<'d, T: Kinds<'d, Zero, Host: Host>, K: ring::raw::Kernel> Worker<'_, 'd, T, K> {
    const BASE: wake::At = {
        assert!(T::LAND > 0 && (!T::WHOLE || T::LAND == u32::MAX));
        assert!(T::WIDTH <= STOP);
        more(T::NEED, T::MORE);
        let base = wake::At::FIRST.after(T::BELLS);
        assert!(base.fits());
        base
    };

    pub fn watch(&mut self, stop: impl fd::AsFd) -> Result<(), Watch> {
        use dope::queue::One;
        let _ = Self::BASE;
        let slot = self.ring.files(1).ok_or(Watch::Files)?.at(0);
        self.ring
            .install(slot, stop.as_fd())
            .map_err(Watch::Install)?;
        let slots = self.ring.room::<One>().map_err(|_full| Watch::Entries)?;
        let _ = slots.ask::<queue::Poll, queue::Tag<STOP>>(slot, 0);
        Ok(())
    }

    pub fn step<F: chore::Front<'d, Host = T::Host>>(
        &mut self,
        now: timer::Tick,
        front: &mut F,
    ) -> Result<ops::ControlFlow<F::Out, timer::Due>, Stopped> {
        use crate::log::Log;
        const { assert!(Self::BASE.after(F::BELLS).fits()) }
        let Self {
            ring,
            bell,
            kinds,
            host,
        } = self;
        let mut batch = ring.batch().most(T::LAND);
        if let Some(handed) = batch.handed() {
            kinds.handed(&handed);
        }
        loop {
            match kinds.land(&mut batch, now, host, bell) {
                Run::Some => {}
                Run::Dry => break,
                Run::Full => {
                    if let Some(handed) = batch.hand() {
                        kinds.handed(&handed);
                    }
                }
                Run::None => {
                    let Some(event) = batch.front() else {
                        break;
                    };
                    let _ = match event.once::<queue::Tag<STOP>, queue::Poll>() {
                        Ok((receipt, _)) => {
                            let _ = receipt.read();
                            return Err(Stopped);
                        }
                        Err(event) => event.stray(),
                    };
                }
            }
        }
        let is_over = batch.is_over();
        kinds.wake(now, host, ring, bell);
        kinds.sweep(now, host, ring, bell);
        if let ops::ControlFlow::Break(out) = front.run(now, host, bell, Self::BASE) {
            return Ok(ops::ControlFlow::Break(out));
        }
        kinds.call(now, host, ring, bell);
        kinds.admit(now, host, ring, bell);
        let is_told = <T::Host as Host>::Log::flush().is_break();
        let rest = if is_over || ring.is_full::<queue::Three>() || !bell.is_empty() {
            timer::Due::PAST
        } else {
            kinds.rest(now, host).min(front.rest())
        };
        Ok(ops::ControlFlow::Continue(if is_told {
            rest
        } else {
            use dope::timer::Span;
            rest.min(now.until(Span::ms(100)))
        }))
    }

    pub fn drive<F: chore::Front<'d, Host = T::Host>>(
        &mut self,
        front: &mut F,
    ) -> Result<F::Out, Stopped> {
        front.wake(self.bell.wake(Self::BASE));
        loop {
            let now = self.ring.now();
            match self.step(now, front)? {
                ops::ControlFlow::Break(out) => return Ok(out),
                ops::ControlFlow::Continue(rest) => self.ring.enter(now, rest),
            }
        }
    }

    pub fn tell(&mut self) {
        self.kinds.tell(self.bell);
    }

    pub fn run(&mut self) {
        use crate::chore::Idle;
        let mut idle = Idle::NEW;
        let Err(Stopped) = self.drive(&mut idle);
    }
}
