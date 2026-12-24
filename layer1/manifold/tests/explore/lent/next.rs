use crate::{lent, search};

/// what can happen next
pub(super) fn next<const W: usize, const D: bool, const B: bool, const F: bool, const S: bool>(
    run: &lent::Run<'_, W, D, B, F, S>,
    work: &lent::Work<'_, '_, W, D, B, F, S>,
) -> Vec<search::Event> {
    use dope_test::play::What;
    let mut events = Vec::with_capacity(16);
    for slot in 2..run.lane {
        use crate::{
            conn::life::{Ebb, Stage},
            lent::{Move, NONE},
        };
        let at = slot as usize - 2;
        let id = run.clients.ids[at];
        let mut add = |action| events.push(search::Event::Lent(slot as u8, action));
        if run.clients.next < run.case.scripts.len() && run.net.at(slot).is_flying(What::Accept) {
            add(Move::Come);
        }
        if id == NONE {
            continue;
        }
        for what in [What::Pick, What::Send] {
            let Some(flight) = run.net.at(slot).peek(what) else {
                continue;
            };
            if what == What::Send {
                add(Move::Sent(flight.bytes.len()));
                if flight.bytes.len() > 1 && !run.case.is_whole {
                    add(Move::Sent(1));
                }
            } else {
                let peer = &run.peers[id];
                let left = run.case.scripts[id].len() - peer.sent;
                if !peer.ended && left > 0 {
                    let n = left.min(run.net.at(slot).room());
                    if n == 0 {
                        add(Move::Dry);
                    } else {
                        add(Move::Bytes(n));
                        if n > 1 && !run.case.is_whole {
                            add(Move::Bytes(1));
                        }
                    }
                }
                add(if flight.told { Move::Gone } else { Move::End });
            }
            if run.path.budget.error > 0 || flight.told {
                add(Move::Fail(what));
            }
        }
        if run.net.at(slot).is_flying(What::Shut) {
            add(Move::Fin);
        }
        if run.net.at(slot).is_flying(What::End) {
            add(Move::Over);
        }
        let tail = match work.kinds.0.rows.get(at).map(|row| &row.stage) {
            Some(Stage::Ebb(Ebb::Tail(_, tail))) => Some(tail.asked.is_some()),
            _ => None,
        };
        if let Some(is_asked) = tail {
            // no due while the question is under way
            if !is_asked {
                add(Move::Ask);
                add(Move::Never);
            } else if run.net.at(slot).is_flying(What::Untaken) {
                add(Move::Left(false));
                add(Move::Left(true));
            }
        } else if run.path.budget.late > 0 && !work.kinds.0.sweep.get(at).is_none() {
            add(Move::Late);
        }
        if run.path.budget.push > 0 && work.host.logs[id].wake.is_some() {
            add(Move::Push);
        }
    }
    if run.path.budget.knock > 0
        && run.clients.next < run.case.scripts.len()
        && run.net.at(1).is_flying(What::Poll)
    {
        events.push(search::Event::Knock);
    }
    if run.net.at(run.lane).is_flying(What::Recv) {
        if !run.orders.is_empty() {
            events.push(search::Event::Answer);
        }
        if run.path.budget.dead > 0 {
            events.push(search::Event::Dead);
        }
    }
    match run.path.held {
        None => events.push(search::Event::Hold),
        Some(search::Event::Hold) => {}
        Some(_) if run.path.more + 2 < run.case.rows() => events.push(search::Event::And),
        Some(_) => {}
    }
    events.push(search::Event::Empty);
    events
}
