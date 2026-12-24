use crate::common;
use dope::{queue, timer};
use dope_manifold::{conn, io};
use std::ops;

/// asks to be called some milliseconds after each message, or never
struct Alarm {
    number: u32,
    is_late: bool,
}

impl<'d> io::Protocol<'d> for Alarm {
    /// connections so far, and the rows called
    type Host = common::Host<(u32, Vec<u32>)>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 16;
    const TX: usize = 1;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(host: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        let number = host.0.0;
        host.0.0 += 1;
        Self {
            number,
            is_late: false,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { host, io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope_manifold::io::Step;
        use std::mem::take;
        if take(&mut self.is_late) {
            host.0.1.push(self.number);
        }
        let now = wire.seen.now;
        let Some(&mut [high, low]) = wire.input.take(2) else {
            return Ok(Step::Rest.into());
        };
        let ms = u16::from_be_bytes([high, low]);
        Ok(if ms == u16::MAX {
            Step::Rest.into()
        } else {
            Step::Rest.by(now.after(timer::Span::ms(ms.into())))
        })
    }

    fn late(&mut self, _: Option<&mut ()>) -> ops::ControlFlow<()> {
        self.is_late = true;
        ops::ControlFlow::Continue(())
    }
}

struct Kind;

impl io::Pace for Kind {
    const SHUT: Option<timer::Span> = None;
}

impl<'d> conn::Kind<'d> for Kind {
    type Protocol = Alarm;
    type Intake = conn::Own<4096>;
    type Pace = Self;
    type Door = conn::Listen<'d, common::Gauge, 1>;
    const BESIDE: bool = false;
}

/// every row is called on time, never early, and the worker never sleeps past a due
#[test]
fn called() {
    use dope_sys::ring::Depth;
    use dope_test::Dice;
    let mut dice = Dice(987_654_321);
    let depth = [Depth::fixed::<4096>(), Depth::fixed::<8192>()];
    for count in [1, 1023, 1024, 1025, 4000] {
        use crate::common::run;
        run::<Kind, _>(count, depth, |t| {
            t.fill(count);
            let mut ms = (1 << 32) - 300;
            t.lab.time(ms);
            t.lab.calm();
            let mut list = vec![u64::MAX; count as usize];
            for _ in 0..4000 {
                let row = dice.roll(list.len());
                match dice.roll(8) {
                    0 => ms += dice.roll(8) as u64,
                    1 => {
                        list[row] = u64::MAX;
                        t.peer(row as u32).bytes(&u16::MAX.to_be_bytes());
                    }
                    _ => {
                        let delay = dice.roll(256) as u16;
                        list[row] = ms + u64::from(delay) + 1;
                        t.peer(row as u32).bytes(&delay.to_be_bytes());
                    }
                }
                t.lab.time(ms);
                let rest = t.lab.calm().get();
                let called = &mut t.lab.work.host.0.1;
                called.sort_unstable();
                let is_due = |row: &u32| list[*row as usize] <= ms;
                assert!(called.iter().copied().eq((0..count).filter(is_due)));
                for row in called.drain(..) {
                    list[row as usize] = u64::MAX;
                }
                assert!(list.iter().all(|&time| ms.saturating_add(rest) <= time));
            }
        });
    }
}
