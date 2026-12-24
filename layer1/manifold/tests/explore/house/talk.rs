use crate::{conn, house, io, rows, worker};
use dope::timer;
use std::ops;

/// silent for so long it says a word by itself, if it has dues
const DUE: timer::Span = timer::Span::ms(3 * house::TICK.get());

/// answers each question of two bytes, and says what there is to say; `FIRST`: a greeting too
pub(super) struct Talk<const FIRST: bool> {
    greets: bool,
    pub(super) due: timer::Due,
}

pub(super) struct Town {
    /// whether there is something to say to a row
    pub(super) bells: [bool; house::ROWS],
    pub(super) words: house::Words,
}

impl worker::Host for Town {
    type Log = ();
}

pub(super) enum Haste {}

impl io::Pace for Haste {
    const IDLE: timer::Span = timer::Span::ms(1_000_000);
    const READ: timer::Span = timer::Span::ms(1_100_000);
    const WAIT: timer::Span = timer::Span::ms(1_200_000);
    const SEND: timer::Span = timer::Span::ms(1_300_000);
    const SHUT: Option<timer::Span> = Some(timer::Span::ms(2 * house::TICK.get()));
}

pub(super) struct Side<const FIRST: bool>;

impl<'d, const FIRST: bool> conn::Kind<'d> for Side<FIRST> {
    type Protocol = Talk<FIRST>;
    type Intake = conn::Pick<{ house::ROWS as u32 }, { house::WINDOWS }>;
    type Pace = Haste;
    type Door = conn::Listen<'d, rows::Space, 1>;
    const BESIDE: bool = true;
}

impl<'d, const FIRST: bool> io::Protocol<'d> for Talk<FIRST> {
    type Host = Town;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = ();
    const RX: usize = 4;
    const TX: usize = house::SIZE;
    const DUPLEX: bool = true;
    const FIRST: bool = FIRST;

    fn open(_: &mut Town, (): &mut (), _: io::Origin) -> Self {
        Self {
            greets: FIRST,
            due: timer::Due::NONE,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        turn: crate::io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, ()> {
        let crate::io::Turn { host, io, .. } = turn;
        let (now, bell) = (io.seen.now, &mut host.bells[io.seen.row as usize]);
        loop {
            use crate::io::Step;
            let asks = io.input.bytes().len() >= 2;
            let is_late = self.due.is_past(now);
            let all = [asks, *bell, self.greets, is_late];
            if !all.contains(&true) {
                let is_done = io.input.is_empty();
                return Ok(if is_done { Step::Rest } else { Step::Read }.by(self.due));
            }
            let bits = all
                .iter()
                .rev()
                .fold(0, |bits, bit| 2 * bits + u8::from(*bit));
            if io.out.space().put(&[b'0' + bits; house::SIZE]).is_err() {
                return Ok(io.out.tide().full().into());
            }
            if asks {
                let _ = io.input.take(2);
            }
            (*bell, self.greets) = (false, false);
            if host.words.dues {
                self.due = now.after(DUE);
            }
            if host.words.spends && io.input.bytes().len() >= 2 {
                return Ok(Step::Spent.into());
            }
        }
    }

    /// its due is over: one more turn, in which it says its word
    fn late(&mut self, _: Option<&mut ()>) -> ops::ControlFlow<()> {
        ops::ControlFlow::Continue(())
    }
}
