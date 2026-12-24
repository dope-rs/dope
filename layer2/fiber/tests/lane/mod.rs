use dope::timer;
use dope_manifold::{conn, desk, io};
use std::{collections, marker};

mod bad;
pub mod pool;
pub mod shapes;
pub mod world;

pub use bad::Bad;
pub use pool::{Feed, Host, Peer, Place, Posts, Users, rooms, rows};
pub use shapes::{Byte, Bytes, Change, Lines, Noted, Text, View};
pub use world::{Game, Mail, Talk, World, play, salt};

/// part of an answer, more follows
pub const MORE: u8 = 255;
/// the question failed
pub const FAIL: u8 = 254;
/// the question may be retried
pub const BACK: u8 = 253;

/// the length and the reply of each answer in `bytes`, `None` if more follows
pub fn frame(bytes: &[u8], says: &[(usize, Option<u8>)]) -> Vec<u8> {
    let mut frame = vec![says.len() as u8];
    for &(count, reply) in says {
        frame.extend([count as u8, reply.unwrap_or(MORE)]);
    }
    frame.extend(bytes);
    frame
}

pub struct Link<'d, U: Peer, T> {
    tags: collections::VecDeque<desk::Tag<'d, U>>,
    rest: bool,
    long: Option<u8>,
    peer: marker::PhantomData<fn(T)>,
}

impl<'d, U: Peer, T> io::Protocol<'d> for Link<'d, U, T>
where
    Host<'d, T>: desk::Lend<'d, U>,
{
    type Host = Host<'d, T>;
    type Hold = desk::Lane<'d, U>;
    type Work = ();
    type Load = &'d [u8];
    type Error = desk::Miss;
    const RX: usize = 128;
    const TX: usize = 64;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut Self::Host, _: &mut Self::Hold, _: io::Origin) -> Self {
        Self {
            tags: collections::VecDeque::new(),
            rest: false,
            long: None,
            peer: marker::PhantomData,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { hold, host, io, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, desk::Miss> {
        use dope_manifold::{
            desk::{Desk, Lend},
            io::Step,
        };
        let pool: &mut Desk<'d, U> = host.desk();
        if io.seen.ended {
            return Err(desk::Miss::Long);
        }
        let input = &mut io.input;
        if self.rest || input.bytes().first() == Some(&MORE) {
            if !self.rest {
                input.take(1).expect("stream");
            }
            let mut order = self.tags.front().expect("stream").open(pool);
            let credit = order.credit();
            assert!(credit <= U::MOST);
            let n = input.bytes().len().min(credit as usize);
            assert!(order.part(input, n).is_ok());
            self.rest = !input.is_empty();
            if self.rest {
                return Ok(Step::Wait.into());
            }
        } else if let Some(&count) = input.bytes().first() {
            if count == 0 {
                hold.clean(pool);
            }
            let says = input.take(1 + 2 * usize::from(count)).expect("says");
            for say in says[1..].as_chunks::<2>().0 {
                let mut order = self.tags.front().expect("order").open(pool);
                if !U::ENDLESS {
                    let credit = order.credit();
                    assert!(credit == u32::MAX || credit <= U::MOST);
                }
                if say[1] == MORE {
                    assert!(order.part(input, say[0].into()).is_ok());
                    continue;
                }
                let tag = self.tags.pop_front().expect("order");
                match say[1] {
                    FAIL => tag.fail(pool, desk::Miss::Long),
                    BACK => tag.again(pool, desk::Miss::Lost),
                    reply => {
                        assert!(tag.open(pool).part(input, say[0].into()).is_ok());
                        tag.done(pool, reply);
                    }
                }
            }
            if input.bytes() == [FAIL] {
                return Err(desk::Miss::Long);
            }
            assert!(input.is_empty());
        }
        let wake = io.seen.wake();
        loop {
            if let Some(query) = self.long {
                let mut order = self.tags.back().expect("a long question").open(pool);
                let bytes = order.bytes();
                let count = bytes.len();
                if count != 0 {
                    let text = [&[query, count as u8], bytes].concat();
                    io.out.space().put(&text).map_err(|_| desk::Miss::Long)?;
                    order.taken(count);
                }
                if !order.is_fin() {
                    break;
                }
                self.long = None;
            }
            let Some(next) = hold.pull(pool, wake) else {
                break;
            };
            use dope_manifold::desk::Next;
            let pull = match next {
                Next::Reset(pin) => {
                    io.out
                        .space()
                        .put(&[pin, MORE])
                        .map_err(|_| desk::Miss::Long)?;
                    break;
                }
                Next::Query(pull) => pull,
            };
            let asked = pull.ask();
            if !asked.is_fin {
                let (tag, query) = pull.mark(0);
                self.tags.push_back(tag);
                self.long = Some(query);
                continue;
            }
            let mut text = vec![*asked.query, asked.bytes.len() as u8];
            text.extend(asked.bytes);
            io.out.space().put(&text).map_err(|_| desk::Miss::Long)?;
            let (tag, _) = pull.mark(usize::MAX);
            self.tags.push_back(tag);
        }
        Ok(Step::Rest.into())
    }
}

impl<'d, U: Peer, T> desk::Carry<'d, U> for Link<'d, U, T>
where
    Host<'d, T>: desk::Lend<'d, U>,
{
    fn blame(_: io::Cause<&desk::Miss>) -> desk::Miss {
        desk::Miss::Long
    }
}

impl<U: Peer, T> io::Pace for Link<'_, U, T> {
    const READ: timer::Span = timer::Span::NEVER;
    const WAIT: timer::Span = timer::Span::NEVER;
    const SEND: timer::Span = timer::Span::NEVER;
    const SHUT: Option<timer::Span> = None;
    const UNITS: u32 = 64;
}

impl<'d, U: Peer, T> conn::Kind<'d> for Link<'d, U, T>
where
    Host<'d, T>: desk::Lend<'d, U>,
{
    type Protocol = Self;
    type Intake = conn::Own<1>;
    type Pace = Self;
    type Door = desk::Dial<'d, U>;
    const BESIDE: bool = true;
}
