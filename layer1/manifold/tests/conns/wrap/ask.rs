use dope::{queue, timer, wake};
use dope_manifold::{conn, io, keep};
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

    /// the bell of one stream, or of its row
    pub(crate) fn ring(&mut self, work: &mut impl keep::Keep<'d, Self>, bell: Option<u32>) {
        work.rung(bell, self);
    }

    pub(crate) fn new(most: usize) -> Self {
        Self {
            slots: keep::Stock::new(most),
            rows: keep::Stock::new(most),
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

/// what gifts of `count` places leave nothing of
pub(crate) fn purse(count: u64) -> conn::Purse {
    use dope::{limit::Purse, random::Seed};
    use dope_test::Stock as _;
    let cut = Purse {
        pool: 2 * count * Slot::SIZE as u64,
        ..().purse()
    };
    conn::Purse::new(cut, &Seed::from_bytes([5; 16]))
}

pub(crate) fn pass<'d>(bell: &'d wake::Bell, purse: conn::Ranks<'d>) -> io::Pass<'d> {
    use dope::wake::At;
    use dope_test::Clock;
    io::Pass {
        now: Clock::tick(0),
        bell,
        bells: At::FIRST.rows(0),
        purse,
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
