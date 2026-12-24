use crate::io;
use dope::timer;
use std::pin;

mod far;
mod kept;
mod lazy;
mod lines;
mod live;
mod member;
mod message;
mod setup;
mod streams;
mod table;
mod work;

pub use far::Far;
pub(crate) use kept::Kept;
pub use lazy::Lazy;
pub use live::Live;
pub use member::Member;
pub use message::Message;
pub(crate) use setup::Setup;
pub use streams::{Streams, opens::Opens, seat::Seat, slot::Slot, turned::Turned, vacant::Vacant};
pub use table::Table;
pub use work::Work;

pub(crate) fn after(now: timer::Tick, span: timer::Span) -> timer::Due {
    if span == timer::Span::NEVER || span == timer::Span::ZERO {
        now.after(span)
    } else {
        now.after(timer::Span::ms(span.get() - 1))
    }
}

pub(crate) fn deadline<A: io::Pace>(
    step: io::Step,
    read: timer::Due,
    now: timer::Tick,
) -> timer::Due {
    match step {
        io::Step::Read => read,
        io::Step::Wait => now.after(A::WAIT),
        io::Step::Room => after(now, A::SEND),
        io::Step::Spent => now.after(A::READ),
        io::Step::Rest | io::Step::Close | io::Step::Stuck => timer::Due::NONE,
    }
}

/// state kept across turns; wrap a type of your own in `Plain`
///
/// ```compile_fail,E0277
/// use dope_manifold::keep::Keep;
///
/// fn work<'d, W: Keep<'d, ()>>() {}
/// work::<u32>();
/// ```
pub trait Keep<'d, H>: Kept<'d, H> {}

impl<'d, H, T: Kept<'d, H>> Keep<'d, H> for T {}

#[derive(Default)]
pub struct Plain<T>(pub T);

impl<H, T: Default> Kept<'_, H> for Plain<T> {
    fn make(_: &mut H, _: &mut Setup) -> Self {
        Self::default()
    }

    #[inline(always)]
    fn quit(&mut self, _: &mut H) {
        *self = Self::default();
    }
}

/// works for reuse
pub struct Stock<S> {
    free: Vec<S>,
}

impl<S> Stock<S> {
    /// keeps at most `most` works, which whoever makes it has paid for
    pub fn new(most: usize) -> Self {
        Self {
            free: Vec::with_capacity(most),
        }
    }

    /// keeps a work, or returns it
    fn give(&mut self, own: S) -> Option<S> {
        if self.free.len() == self.free.capacity() {
            return Some(own);
        }
        self.free.push(own);
        None
    }
}

pub trait Lent<S> {
    fn stock(&mut self) -> &mut Stock<S>;
}

impl<S> Lent<S> for Stock<S> {
    fn stock(&mut self) -> &mut Self {
        self
    }
}

/// a work that is not kept yet
pub struct New<'t, W> {
    own: &'t mut W,
    kept: &'t mut bool,
}

impl<'t, W> New<'t, W> {
    /// keeps the work until the message is over
    ///
    /// ```compile_fail,E0382
    /// fn twice(new: dope_manifold::keep::New<'_, u8>) {
    ///     let one = new.keep();
    ///     let two = new.keep();
    /// }
    /// ```
    pub const fn keep(self) -> &'t mut W {
        *self.kept = true;
        self.own
    }
}

/// how the last message of a turn stands
pub(crate) enum Went {
    /// over, and no input is left
    Over(timer::Due),
    On(io::Pause),
}

/// how a turn ended, and whether its message progressed
#[derive(Clone, Copy, Debug)]
#[must_use]
pub struct Said {
    pub pause: io::Pause,
    pub moved: bool,
}

impl Went {
    pub(crate) fn pause(self) -> io::Pause {
        match self {
            Self::Over(due) => io::Step::Rest.by(due),
            Self::On(pause) => pause,
        }
    }

    /// adds whether the protocol progressed
    pub(crate) fn told<'d, P: io::Protocol<'d>>(self, inner: &mut P, took: bool) -> Said {
        Said {
            pause: self.pause(),
            moved: inner.has_moved(took),
        }
    }
}

/// one walk over the streams that are ready or late
pub struct Round {
    left: u128,
}

/// one stream of `Streams`
pub struct Stream<'a, 'd, P: io::Protocol<'d>, X> {
    pub at: usize,
    pub own: &'a mut X,
    pub live: Live<'a, 'd, P>,
}

/// how a `Still` was used since its last reset
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Use {
    Blank,
    Live,
    Kept,
}

/// a pinned work, reset in place
pub struct Still<T> {
    own: pin::Pin<Box<T>>,
    pub used: Use,
}

impl<T> Still<T> {
    pub fn pin(&mut self) -> pin::Pin<&mut T> {
        self.used = Use::Live;
        self.own.as_mut()
    }

    pub fn parts(&mut self) -> (pin::Pin<&mut T>, &mut Use) {
        (self.own.as_mut(), &mut self.used)
    }

    #[inline(never)]
    fn clear(&mut self)
    where
        T: Default,
    {
        self.used = Use::Blank;
        self.own.set(T::default());
    }
}

impl<H, T: Default> Kept<'_, H> for Still<T> {
    fn make(_: &mut H, _: &mut Setup) -> Self {
        Self {
            own: Box::pin(T::default()),
            used: Use::Blank,
        }
    }

    #[inline(always)]
    fn quit(&mut self, _: &mut H) {
        if self.used != Use::Blank {
            self.clear();
        }
    }
}
