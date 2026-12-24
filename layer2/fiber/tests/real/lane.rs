use crate::talk;
use dope::timer;
use dope_manifold::{conn, desk, io};
use std::collections;

pub(super) struct Link<'d> {
    tags: collections::VecDeque<desk::Tag<'d, talk::Pool>>,
}

impl<'d> io::Protocol<'d> for Link<'d> {
    type Host = talk::Host<'d>;
    type Hold = desk::Lane<'d, talk::Pool>;
    type Work = ();
    type Load = &'d [u8];
    type Error = ();
    const RX: usize = 4096;
    const TX: usize = 64;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut talk::Host<'d>, _: &mut Self::Hold, _: io::Origin) -> Self {
        Self {
            tags: collections::VecDeque::new(),
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { hold, host, io, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, ()> {
        use dope_manifold::{
            desk::{Lend, Next},
            io::Step,
        };
        let pool = host.desk();
        let input = &mut io.input;
        while let [high, low, rest @ ..] = input.bytes() {
            let size = usize::from(u16::from_be_bytes([*high, *low]));
            if rest.len() < size {
                break;
            }
            input.take(2);
            let tag = self.tags.pop_front().expect("order");
            assert!(tag.open(pool).part(input, size).is_ok());
            tag.done(pool, ());
        }
        let done = input.is_empty();
        let wake = io.seen.wake();
        while let Some(Next::Query(pull)) = hold.pull(pool, wake) {
            let (tag, query) = pull.mark(usize::MAX);
            self.tags.push_back(tag);
            assert!(io.out.space().put(&[query]).is_ok());
        }
        Ok(if done { Step::Rest } else { Step::Read }.into())
    }
}

impl<'d> desk::Carry<'d, talk::Pool> for Link<'d> {
    fn blame(_: io::Cause<&()>) -> desk::Miss {
        desk::Miss::Lost
    }
}

impl io::Pace for Link<'_> {
    const READ: timer::Span = timer::Span::ms(1000);
    const WAIT: timer::Span = Self::READ;
    const SEND: timer::Span = Self::READ;
    const SHUT: Option<timer::Span> = None;
    const UNITS: u32 = 64;
}

impl<'d> conn::Kind<'d> for Link<'d> {
    type Protocol = Self;
    type Intake = conn::Own<1>;
    type Pace = Self;
    type Door = desk::Dial<'d, talk::Pool>;
    const BESIDE: bool = true;
}
