use crate::lent;

/// what tells one state of a game from another
pub(super) fn key<const W: usize, const D: bool, const B: bool, const F: bool, const S: bool>(
    run: &lent::Run<'_, W, D, B, F, S>,
    work: &mut lent::Work<'_, '_, W, D, B, F, S>,
) -> u128 {
    use crate::view;
    use std::hash::Hash;
    let mut hashes = view::hashes();
    for h in &mut hashes {
        use crate::{
            lent::ROWS,
            rows::{held, orders},
            view::{pool, stage},
        };
        use dope_test::play::What;
        stage(&mut work.kinds.1, h);
        let held = held(&work.kinds.0.rows);
        pool(&work.host.users, &held, h);
        orders(&work.kinds.1.rows, &work.host.users, &held, h);
        let side = &work.kinds.0;
        side.stock.free.hash(h);
        for (at, row) in side.rows.iter().enumerate() {
            use crate::{
                conn::life::Stage,
                lent::receive,
                rows::{Pass, Probe},
            };
            use std::mem::discriminant;
            let stage = &row.stage;
            discriminant(stage).hash(h);
            let due = side.sweep.get(at);
            due.is_none().hash(h);
            Probe::<D, F>::is_own(due, run.path.now).hash(h);
            let seat = match stage {
                Stage::Open(talk) => {
                    use crate::conn::life::Phase;
                    let Pass = talk.pass;
                    talk.protocol.hash(h);
                    let (kind, seat) = match &talk.phase {
                        Phase::Idle | Phase::Rest(_) => (0u8, None),
                        Phase::Held(s) | Phase::Live(s) => (1, Some(s)),
                        Phase::Bye(s) => (2, Some(s)),
                    };
                    kind.hash(h);
                    let Some(seat) = seat else {
                        row.is_quiet().hash(h);
                        receive(&row.wire).hash(h);
                        continue;
                    };
                    seat
                }
                Stage::Ebb(ebb) => {
                    use crate::conn::life::Ebb;
                    discriminant(ebb).hash(h);
                    match ebb {
                        Ebb::Fall(s, ..) | Ebb::Shut(s, _) | Ebb::Tail(s, ..) => s,
                    }
                }
                _ => continue,
            };
            let (own, message) = (&seat.guest.own, &seat.guest.message);
            (
                message.far.blank,
                &seat.keep.0.0,
                own.wait,
                seat.guest.until.is_none(),
                message.read.is_none(),
            )
                .hash(h);
            if let Some(left) = &own.left {
                use crate::conn::seat::pick::Tx;
                (left.came.text.as_ref(), left.behind.as_ref()).hash(h);
                discriminant(&left.tx).hash(h);
                if let Tx::Bytes(_, step, n) = left.tx {
                    (step, n).hash(h);
                }
            }
            receive(&row.wire).hash(h);
            (own.left.is_some(), own.gone.is_some()).hash(h);
        }
        if !run.case.cut.is_wide() {
            use std::cell::Cell;
            let pot = &work.host.purse.0;
            for rank in pot.guests.ranks.borrow().iter() {
                rank.held.hash(h);
            }
            let coming = pot.sums.coming.each_ref().map(Cell::get);
            (coming, pot.guests.goes.get(), pot.guests.drawn.get()).hash(h);
        }
        for log in &work.host.logs {
            (log.wake.is_some(), log.push, &log.out).hash(h);
        }
        for bit in 0..=ROWS as u32 {
            use dope_test::Ear;
            Ear(work.bell).is_rung(bit).hash(h);
        }
        run.net.at(1).is_flying(What::Poll).hash(h);
        run.net.at(run.lane).is_flying(What::Recv).hash(h);
        for slot in 2..run.lane {
            let flight = run.net.at(slot).peek(What::Pick);
            flight.map_or(0, |held| held.left).hash(h);
            for what in [
                What::Accept,
                What::Pick,
                What::Send,
                What::Shut,
                What::End,
                What::Untaken,
            ] {
                let flight = run.net.at(slot).peek(what);
                flight.map(|f| (f.told, f.bytes)).hash(h);
            }
        }
        (
            &run.peers,
            run.clients.ids,
            (run.clients.next, run.clients.knocks, run.clients.seats),
            &run.orders,
            run.path.budget,
            run.path.held,
            run.path.more,
        )
            .hash(h);
    }
    view::key(hashes)
}
