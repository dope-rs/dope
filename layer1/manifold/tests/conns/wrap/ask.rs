use dope::{queue, timer};
use dope_manifold::{io, keep};
use std::ops;

type Byte = keep::Plain<u8>;
type Slot = keep::Slot<Byte, Byte>;
pub(crate) type Many<'d, const N: usize> = keep::Streams<'d, Ask, Byte, N>;

pub(crate) struct Host<'d> {
    slots: keep::Stock<Slot>,
    rows: keep::Stock<Box<Many<'d, 100>>>,
}

impl<'d> Host<'d> {
    pub(crate) fn quit(&mut self, work: &mut impl keep::Keep<'d, Self>) {
        work.quit(self);
    }

    pub(crate) fn new(more: u32) -> Self {
        Self {
            slots: keep::Stock::new(more),
            rows: keep::Stock::new(0),
        }
    }
}

impl keep::Lent<Slot> for Host<'_> {
    fn stock(&mut self) -> &mut keep::Stock<Slot> {
        &mut self.slots
    }
}

impl<'d> keep::Lent<Box<Many<'d, 100>>> for Host<'d> {
    fn stock(&mut self) -> &mut keep::Stock<Box<Many<'d, 100>>> {
        &mut self.rows
    }
}

/// does what the last letter says
pub(crate) struct Ask;

impl io::Pace for Ask {
    const WAIT: timer::Span = timer::Span::ms(500);
    const SEND: timer::Span = timer::Span::ms(50);
    const SHUT: Option<timer::Span> = None;
    const UNITS: u32 = 1;
}

impl<'d> io::Protocol<'d> for Ask {
    type Host = Host<'d>;
    type Hold = ();
    type Work = Byte;
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 1;
    const TX: usize = 64;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Host<'d>, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { io: wire, work, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope_manifold::io::Step;
        let work = work.keep();
        if let Some(byte) = wire.input.take(1) {
            work.0 = byte[0];
        }
        match work.0 {
            b'r' | b'p' => Ok(Step::Read.into()),
            b's' => Ok(Step::Spent.into()),
            b'c' => Ok(Step::Close.into()),
            b'a' | b'b' => loop {
                use dope_manifold::io::Text;
                let text = Text::Bytes(&[work.0; 64], &mut 0);
                if let Err(step) = wire.out.send(text) {
                    return Ok(step.into());
                }
            },
            b'1' => {
                let by = wire.seen.now.after(timer::Span::ms(50));
                Ok(Step::Wait.by(by))
            }
            b'2' => Ok(Step::Wait.into()),
            b'!' => {
                wire.out.space().put(b"504")?;
                Ok(Step::Rest.into())
            }
            _ => {
                assert_eq!(work.0, 0);
                wire.seen.wake().wake();
                Ok(Step::Wait.into())
            }
        }
    }

    fn late(&mut self, work: Option<&mut Byte>) -> ops::ControlFlow<()> {
        let work = work.expect("active");
        match work.0 {
            b'1' => {
                work.0 = b'!';
                ops::ControlFlow::Continue(())
            }
            b'p' => ops::ControlFlow::Continue(()),
            name => {
                assert!(matches!(name, b'2' | b'r'));
                ops::ControlFlow::Break(())
            }
        }
    }
}
