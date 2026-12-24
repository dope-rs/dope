use crate::{lookup, wire};
use dope::timer;
use dope_manifold::{conn, desk, io};
use std::marker;

pub(crate) const ANSWER: timer::Span = timer::Span::ms(2_000);

/// a connection to a name server, over TCP (RFC 7766)
pub struct Lane<'d, H: crate::Hear<'d, I>, I = ()> {
    talk: wire::Talk<'d, H::Path>,
    host: marker::PhantomData<fn(&mut H, I)>,
}

impl<'d, H: crate::Hear<'d, I>, I> conn::Kind<'d> for Lane<'d, H, I> {
    type Protocol = Self;
    type Intake = conn::Own<{ crate::LANES }>;
    type Pace = Self;
    type Door = desk::Dial<'d, crate::Lookup<H::Path>, I>;
    const BESIDE: bool = true;
}

impl<'d, H: crate::Hear<'d, I>, I> io::Pace for Lane<'d, H, I> {
    const IDLE: timer::Span = ANSWER;
    const READ: timer::Span = ANSWER;
    const WAIT: timer::Span = ANSWER;
    const SEND: timer::Span = ANSWER;
    const SHUT: Option<timer::Span> = None;
    const UNITS: u32 = 1;
}

impl<'d, H: crate::Hear<'d, I>, I> io::Protocol<'d> for Lane<'d, H, I> {
    type Host = H;
    type Hold = desk::Lane<'d, crate::Lookup<H::Path>>;
    type Work = ();
    type Load = &'d [u8];
    type Error = wire::Flaw;
    const RX: usize = 2 + u16::MAX as usize;
    const TX: usize = lookup::DEPTH * wire::MOST;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut H, _: &mut Self::Hold, _: io::Origin) -> Self {
        Self {
            talk: wire::Talk::BLANK,
            host: marker::PhantomData,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { hold, host, io, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, wire::Flaw> {
        use dope_manifold::{desk::Next, io::Step};
        let desk = host.desk();
        while let Some(head) = io.input.bytes().first_chunk()
            && let Some(frame) = io.input.take(2 + usize::from(u16::from_be_bytes(*head)))
        {
            self.talk.hear(desk, &frame[2..])?;
        }
        let wake = io.seen.wake();
        while let Some(Next::Query(pull)) = hold.pull(desk, wake) {
            use crate::wire::query::write;
            let pull = pull.slot();
            let mut space = io.out.space();
            if write(pull.ask().query, pull.number(), &mut space).is_err() {
                return Ok(io.out.tide().full().into());
            }
            self.talk.ask(pull.mark(usize::MAX));
        }
        let step = if self.talk.is_over() {
            Step::Rest
        } else {
            Step::Read
        };
        Ok(step.into())
    }
}

impl<'d, H: crate::Hear<'d, I>, I> desk::Carry<'d, crate::Lookup<H::Path>> for Lane<'d, H, I> {
    fn blame(cause: io::Cause<&wire::Flaw>) -> crate::Fault {
        match cause {
            io::Cause::Native(code) => crate::Fault::Native(code),
            io::Cause::Late => crate::Fault::Late,
            io::Cause::Protocol(flaw) => crate::Fault::Wire(*flaw),
            io::Cause::Done
            | io::Cause::Peer
            | io::Cause::Full
            | io::Cause::Spare
            | io::Cause::Layer => crate::Fault::Closed,
        }
    }
}
