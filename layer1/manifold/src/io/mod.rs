use crate::keep;
use dope::{timer, wake};
use dope_sys::socket::addr;
use o3::data::bytes;
use std::marker;

mod cause;
mod frame;
mod gone;
mod input;
mod joined;
mod pace;
mod pause;
mod protocol;
mod room;
mod shared;
mod space;
pub(crate) mod tcp;
mod within;

pub use cause::Cause;
pub use frame::Frame;
pub use gone::Gone;
pub use input::Input;
pub use joined::Joined;
pub use pace::Pace;
pub use pause::Pause;
pub use protocol::Protocol;
pub use room::Room;
pub(crate) use shared::Shared;
pub use space::Space;
pub use within::Within;

/// brand of a running turn: its stalls answer no other turn
pub struct Here<'t>(marker::PhantomData<fn(&'t ()) -> &'t ()>);

/// brand of what belongs to no turn
pub enum Apart {}

/// every default of `Pace`
pub enum Public {}

impl Pace for Public {}

/// where a connection came from, and what TLS agreed on
#[derive(Clone, Copy)]
pub struct Origin<'a> {
    pub door: u8,
    pub peer: Option<addr::Internet>,
    pub alpn: Option<&'a [u8]>,
    pub leaf: Option<&'a [u8]>,
}

/// what a protocol gets for one turn
pub struct Turn<'t, 'd, P: Protocol<'d>, I> {
    pub hold: &'t mut P::Hold,
    pub work: keep::Work<'t, P::Work>,
    pub host: &'t mut P::Host,
    pub io: I,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Why {
    /// until earlier output is sent
    Room,
    /// larger than an empty buffer, or the output is closed
    Never,
    /// the turn has used up its share
    Spent,
}

/// why nothing more fits; answers only the turn it came from
///
/// ```compile_fail,E0308
/// use dope_manifold::io::{Answer, Io, Stall};
///
/// fn later<'d, A: Io<'d>, B: Io<'d>>(stall: Stall<A::Brand>, next: B) -> Answer<B> {
///     next.again(stall)
/// }
/// ```
pub struct Stall<B> {
    why: Why,
    turn: marker::PhantomData<fn(B) -> B>,
}

impl<B> Stall<B> {
    pub const fn new(why: Why) -> Self {
        Self {
            why,
            turn: marker::PhantomData,
        }
    }

    pub const fn why(&self) -> Why {
        self.why
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Step {
    /// the message needs more input
    Read,
    /// the message is over
    Rest,
    /// until the bell rings or the due
    Wait,
    /// another turn once the stall is over
    Again(Why),
    Close,
}

/// how a turn ends; only its own `io` makes one
#[must_use]
pub struct Answer<I> {
    step: Step,
    until: timer::Due,
    io: marker::PhantomData<fn(I) -> I>,
}

/// an opened answer, for a layer that passes it on
#[must_use]
pub struct Said<B> {
    step: Step,
    until: timer::Due,
    pub(crate) moved: bool,
    turn: marker::PhantomData<fn(B) -> B>,
}

impl<'d, I: Io<'d>> Answer<I> {
    fn new(step: Step) -> Self {
        Self {
            step,
            until: timer::Due::NONE,
            io: marker::PhantomData,
        }
    }

    pub fn by(self, until: timer::Due) -> Self {
        Self { until, ..self }
    }

    pub fn open(self) -> Said<I::Brand> {
        Said {
            step: self.step,
            until: self.until,
            moved: false,
            turn: marker::PhantomData,
        }
    }
}

impl<B> Said<B> {
    pub(crate) const fn rest(until: timer::Due) -> Self {
        Self {
            step: Step::Rest,
            until,
            moved: false,
            turn: marker::PhantomData,
        }
    }

    pub(crate) fn with(self, step: Step) -> Self {
        Self { step, ..self }
    }

    pub const fn step(&self) -> Step {
        self.step
    }

    pub const fn due(&self) -> timer::Due {
        self.until
    }

    pub const fn is_moved(&self) -> bool {
        self.moved
    }

    /// drops the brand of its turn
    pub fn apart(self) -> Said<Apart> {
        Said {
            step: self.step,
            until: self.until,
            moved: self.moved,
            turn: marker::PhantomData,
        }
    }

    pub fn pass<'d, I: Io<'d, Peer = (), Brand = B>>(self, mut io: I) -> Answer<I> {
        let step = match self.step {
            Step::Rest if !io.input().is_empty() => Step::Read,
            step => step,
        };
        Answer::new(step).by(self.until)
    }
}

/// the wire of one turn; it is answered once
///
/// ```compile_fail,E0382
/// use dope_manifold::io::{Answer, Io};
///
/// fn turn<'d, I: Io<'d>>(io: I) -> Answer<I> {
///     let _ = io.wait();
///     io.rest()
/// }
/// ```
pub trait Io<'d>: Sized {
    /// the peer is gone: nothing to read, nowhere to write
    const GONE: bool = false;

    type Peer: Copy;
    type Brand;
    type Load: AsRef<[u8]> + Clone;
    type Room<'r>: Room<'r, Brand = Self::Brand>
    where
        Self: 'r;

    fn now(&self) -> timer::Tick;
    /// when the last input byte landed; earlier than `now` if it waited a pass
    fn landed(&self) -> timer::Tick;
    fn wake(&self) -> wake::Wake<'d>;
    fn is_ended(&self) -> bool;
    /// input bytes read in this turn
    fn taken(&self) -> u32;
    fn spend(&mut self) -> Result<(), Stall<Self::Brand>>;
    fn parts(&mut self, to: Self::Peer) -> (Input<'_>, Self::Room<'_>);
    fn fin(&mut self);

    fn split(&mut self, to: Self::Peer) -> (Input<'_>, Space<'_, Self::Brand>) {
        let (input, room) = self.parts(to);
        (input, room.space())
    }

    fn pour(&mut self, to: Self::Peer, bytes: &[u8]) -> Result<usize, Stall<Self::Brand>> {
        self.split(to).1.pour(bytes)
    }

    /// sends the rest of a load, as much as fits
    fn carry(
        &mut self,
        to: Self::Peer,
        rest: &mut bytes::Rest<Self::Load>,
    ) -> Result<(), Stall<Self::Brand>> {
        loop {
            let left = rest.as_ref();
            if left.is_empty() {
                return Ok(());
            }
            let count = self.pour(to, left)?;
            rest.take(count);
        }
    }

    /// sends back up to `count` input bytes
    fn echo(&mut self, to: Self::Peer, count: usize) -> Result<usize, Stall<Self::Brand>> {
        let (mut input, mut space) = self.split(to);
        let bytes = input.bytes();
        let count = space.pour(&bytes[..count.min(bytes.len())])?;
        input.take(count);
        Ok(count)
    }

    fn frame<const HEAD: usize>(
        &mut self,
        to: Self::Peer,
        rest: &mut bytes::Rest<Self::Load>,
        most: usize,
    ) -> Result<(&mut [u8; HEAD], usize), Stall<Self::Brand>> {
        let left = rest.as_ref();
        let (head, place) = self.split(to).1.frame(left.len().min(most))?;
        let count = place.len();
        place.copy_from_slice(&left[..count]);
        rest.take(count);
        Ok((head, count))
    }

    fn came(&mut self, to: Self::Peer) -> Input<'_> {
        self.parts(to).0
    }

    fn input(&mut self) -> Input<'_>
    where
        Self: Io<'d, Peer = ()>,
    {
        self.came(())
    }

    fn space(&mut self) -> Space<'_, Self::Brand>
    where
        Self: Io<'d, Peer = ()>,
    {
        self.split(()).1
    }

    fn rest(self) -> Answer<Self> {
        Answer::new(Step::Rest)
    }

    fn read(self) -> Answer<Self> {
        Answer::new(Step::Read)
    }

    fn wait(self) -> Answer<Self> {
        Answer::new(Step::Wait)
    }

    fn again(self, stall: Stall<Self::Brand>) -> Answer<Self> {
        Answer::new(Step::Again(stall.why))
    }

    fn close(self) -> Answer<Self> {
        Answer::new(Step::Close)
    }

    fn say(self, step: Step) -> Answer<Self> {
        Answer::new(step)
    }
}

impl<'d, I: Io<'d>> Io<'d> for &mut I {
    const GONE: bool = I::GONE;

    type Peer = I::Peer;
    type Brand = I::Brand;
    type Load = I::Load;
    type Room<'r>
        = I::Room<'r>
    where
        Self: 'r;

    fn now(&self) -> timer::Tick {
        I::now(self)
    }

    fn landed(&self) -> timer::Tick {
        I::landed(self)
    }

    fn wake(&self) -> wake::Wake<'d> {
        I::wake(self)
    }

    fn is_ended(&self) -> bool {
        I::is_ended(self)
    }

    fn taken(&self) -> u32 {
        I::taken(self)
    }

    fn spend(&mut self) -> Result<(), Stall<I::Brand>> {
        I::spend(self)
    }

    fn parts(&mut self, to: I::Peer) -> (Input<'_>, I::Room<'_>) {
        I::parts(self, to)
    }

    fn split(&mut self, to: I::Peer) -> (Input<'_>, Space<'_, I::Brand>) {
        I::split(self, to)
    }

    fn fin(&mut self) {
        I::fin(self)
    }

    fn came(&mut self, to: I::Peer) -> Input<'_> {
        I::came(self, to)
    }

    fn pour(&mut self, to: I::Peer, bytes: &[u8]) -> Result<usize, Stall<I::Brand>> {
        I::pour(self, to, bytes)
    }

    fn carry(
        &mut self,
        to: I::Peer,
        rest: &mut bytes::Rest<I::Load>,
    ) -> Result<(), Stall<I::Brand>> {
        I::carry(self, to, rest)
    }

    fn echo(&mut self, to: I::Peer, count: usize) -> Result<usize, Stall<I::Brand>> {
        I::echo(self, to, count)
    }

    fn frame<const HEAD: usize>(
        &mut self,
        to: I::Peer,
        rest: &mut bytes::Rest<I::Load>,
        most: usize,
    ) -> Result<(&mut [u8; HEAD], usize), Stall<I::Brand>> {
        I::frame(self, to, rest, most)
    }
}
