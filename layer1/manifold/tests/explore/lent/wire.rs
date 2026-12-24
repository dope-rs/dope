use crate::{lent, search};
use dope_test::play;

/// what the network does during one submission
#[derive(Default)]
pub(super) struct Wire {
    /// bytes accepted of each answer
    pub(super) sends: [Option<usize>; lent::ROWS],
    /// the row that input or an end arrives for
    pub(super) here: [bool; lent::ROWS],
    /// the last answer was a short send
    pub(super) full: bool,
}

/// an open choice: every option is walked
type Open = Vec<search::Event>;

impl Wire {
    /// `spoke`: rows with an answer in it, in order
    pub(super) fn new<
        const W: usize,
        const D: bool,
        const B: bool,
        const F: bool,
        const S: bool,
    >(
        run: &mut lent::Run<'_, W, D, B, F, S>,
        work: &lent::Work<'_, '_, W, D, B, F, S>,
        spoke: Vec<usize>,
    ) -> Result<Self, Open> {
        let last = spoke.len() as u32 >= run.case.windows;
        let mut wire = Self::default();
        for at in spoke {
            let n = work.host.logs[run.clients.ids[at]].out.len();
            assert!((1..=4).contains(&n));
            let slot = at as u8 + 2;
            let count = match run.path.way.next() {
                Some(search::Event::Lent(i, lent::Move::Take(n))) if i == slot => n,
                None if run.path.way.finish => n,
                None => {
                    let mut choices = vec![
                        search::Event::Lent(slot, lent::Move::Take(0)),
                        search::Event::Lent(slot, lent::Move::Take(n)),
                    ];
                    if n > 1 && !run.case.is_whole {
                        choices.push(search::Event::Lent(slot, lent::Move::Take(1)));
                    }
                    return Err(choices);
                }
                other => panic!("expected send choice {slot} {other:?}"),
            };
            wire.full |= last && count < n;
            wire.sends[at] = Some(count);
        }
        // rows with a receive in it
        use std::array::from_fn;
        let asks: [bool; lent::ROWS] = from_fn(|at| {
            use crate::conn::seat::pick::Rx;
            let row = work.kinds.0.rows.get(at);
            let is_away = row.is_some_and(|row| matches!(row.wire, Rx::Away(_)));
            is_away && !run.net.at(at as u32 + 2).is_flying(play::What::Pick)
        });
        let count = asks.iter().filter(|asks| **asks).count();
        if count > 1 || wire.sends != [None; lent::ROWS] {
            for at in (0..lent::ROWS).filter(|&at| asks[at]) {
                wire.here[at] = Self::here(run, at)?;
            }
        }
        if wire.here != [false; lent::ROWS] {
            for at in 0..work.kinds.0.rows.len() {
                if wire.sends[at].is_none() && !asks[at] {
                    wire.here[at] = Self::beside(run, at)?;
                }
            }
        }
        Ok(wire)
    }

    /// input there before its receive: it completes in queue order, before later answers
    fn here<const W: usize, const D: bool, const B: bool, const F: bool, const S: bool>(
        run: &mut lent::Run<'_, W, D, B, F, S>,
        at: usize,
    ) -> Result<bool, Open> {
        let id = run.clients.ids[at];
        let script = run.case.scripts[id];
        let sent = run.peers[id].sent;
        let most = (script.len() - sent).min(4);
        if run.peers[id].ended || run.path.way.finish && run.path.way.steps.is_empty() {
            return Ok(false);
        }
        let slot = at as u8 + 2;
        match run.path.way.next() {
            Some(search::Event::Lent(i, lent::Move::Here(count))) if i == slot => {
                run.net.at(slot.into()).say(&script[sent..sent + count]);
                run.peers[id].sent += count;
                Ok(count != 0)
            }
            Some(search::Event::Lent(i, lent::Move::Hush)) if i == slot => {
                run.net.at(slot.into()).hush();
                run.peers[id].ended = true;
                Ok(true)
            }
            None => {
                let mut moves = vec![lent::Move::Here(0), lent::Move::Hush];
                if most > 0 {
                    moves.push(lent::Move::Here(most));
                }
                if most > 1 && !run.case.is_whole {
                    moves.push(lent::Move::Here(1));
                }
                let choice = |action| search::Event::Lent(slot, action);
                Err(moves.into_iter().map(choice).collect())
            }
            other => panic!("expected what lies there {slot} {other:?}"),
        }
    }

    /// input for an idle row while others answer
    fn beside<const W: usize, const D: bool, const B: bool, const F: bool, const S: bool>(
        run: &mut lent::Run<'_, W, D, B, F, S>,
        at: usize,
    ) -> Result<bool, Open> {
        let slot = at as u8 + 2;
        let id = run.clients.ids[at];
        if !run.net.at(slot.into()).is_flying(play::What::Pick)
            || run.peers[id].ended
            || run.path.way.finish && run.path.way.steps.is_empty()
        {
            return Ok(false);
        }
        let script = run.case.scripts[id];
        let sent = run.peers[id].sent;
        let most = (script.len() - sent).min(run.net.at(slot.into()).room());
        if most == 0 {
            return Ok(false);
        }
        match run.path.way.next() {
            Some(search::Event::Lent(i, lent::Move::Beside(count))) if i == slot => {
                if count != 0 {
                    run.net.at(slot.into()).bytes(&script[sent..sent + count]);
                    run.peers[id].sent += count;
                }
                Ok(count != 0)
            }
            None => {
                let choice = |count| search::Event::Lent(slot, lent::Move::Beside(count));
                Err([0, most].map(choice).to_vec())
            }
            other => panic!("expected what comes beside {slot} {other:?}"),
        }
    }
}

/// the worker ends: what the kernel still sends comes back, or its memory would stay for ever
pub(super) fn back<const W: usize, const D: bool, const B: bool, const F: bool, const S: bool>(
    run: &lent::Run<'_, W, D, B, F, S>,
    work: &mut lent::Work<'_, '_, W, D, B, F, S>,
) {
    let lines = || (2..run.lane).map(|slot| run.net.at(slot));
    for line in lines() {
        line.space(None);
    }
    for _ in 0..=2 * lent::ROWS {
        use crate::{chore::Idle, conn::life::Row};
        use dope::timer::Due;
        let mut seats = work.kinds.0.rows.iter().filter_map(Row::seat);
        if !seats.any(|seat| seat.guest.own.is_out()) {
            return;
        }
        work.ring.enter(run.path.now, Due::PAST);
        for line in lines().filter(|line| line.is_flying(play::What::Send)) {
            use libc::ECONNRESET;
            line.fail(play::What::Send, ECONNRESET);
        }
        work.ring.enter(run.path.now, Due::PAST);
        work.host.pass += 1;
        let mut idle = Idle::NEW;
        let _ = work.step(run.path.now, &mut idle);
    }
    panic!("a send that never ends");
}
