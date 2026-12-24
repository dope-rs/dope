use crate::{conn::life, lent};
use dope::timer;
use std::sync::atomic;

/// the most bytes that were lent beyond the pool at once, and how many rows went for it
pub(crate) static OVER: [atomic::AtomicUsize; 2] = [const { atomic::AtomicUsize::new(0) }; 2];

/// the rows as a pass finds them
pub(super) struct Before {
    /// of an open row, if it was at rest, since when
    rests: [Option<Option<Option<timer::Tick>>>; lent::ROWS],
    turns: [Option<u32>; lent::ROWS],
    /// how many guests with loans had gone
    guests: [u32; lent::ROWS],
    /// how much input was kept, and whether an answer waited
    kept: [(usize, bool); lent::ROWS],
}

/// what the laws remember of a row's client
#[derive(Clone, Copy)]
pub(super) struct Note {
    pub(super) came: timer::Tick,
    /// the purse has sent it away, in this pass or in one before
    is_chosen: bool,
    /// its receive was asked for while an answer waited
    pub(super) is_beside: bool,
}

impl Note {
    pub(super) const fn new(came: timer::Tick) -> Self {
        Self {
            came,
            is_chosen: false,
            is_beside: false,
        }
    }
}

impl Before {
    pub(super) fn new<
        const W: usize,
        const D: bool,
        const B: bool,
        const F: bool,
        const S: bool,
    >(
        work: &lent::Work<'_, '_, W, D, B, F, S>,
        turns: [Option<u32>; lent::ROWS],
    ) -> Self {
        use std::array::from_fn;
        let rests = from_fn(|at| {
            let row = work.kinds.0.rows.get(at).filter(|row| row.is_open());
            row.map(|row| row.is_quiet().then_some(row.seen))
        });
        let ranks = work.host.purse.0.guests.ranks.borrow();
        let guests = from_fn(|at| ranks.get(at).map_or(0, |rank| rank.turn));
        let kept = from_fn(|at| {
            let row = work.kinds.0.rows.get(at);
            let own = row.and_then(life::Row::seat).map(|seat| &seat.guest.own);
            own.map_or((0, false), |own| (own.kept(), own.is_out()))
        });
        Self {
            rests,
            turns,
            guests,
            kept,
        }
    }
}

/// a row keeps a page at most; behind an answer that waits it reads on, or the kernel could not hear its peer
pub(super) fn keeps<const W: usize, const D: bool, const B: bool, const F: bool, const S: bool>(
    run: &lent::Run<'_, W, D, B, F, S>,
    work: &lent::Work<'_, '_, W, D, B, F, S>,
    before: &Before,
) {
    let most = if run.case.stays { 7 } else { 4 };
    for (at, (row, (kept, was_out))) in work.kinds.0.rows.iter().zip(before.kept).enumerate() {
        use crate::conn::seat::pick::Tx;
        let Some(left) = row.seat().and_then(|seat| seat.guest.own.left.as_ref()) else {
            continue;
        };
        let size = left.came.text.as_ref().len();
        let beside = left.tx.is_out() || was_out || run.clients.notes[at].is_beside;
        assert!(beside || size <= most.max(kept), "{at} keeps {size}");
        let out = match left.tx {
            Tx::None => 0,
            Tx::Bytes(_, _, n) => n,
            _ => panic!("unexpected cargo"),
        };
        assert!(out + left.behind.len() <= 4);
        assert_ne!(size + out + left.behind.len(), 0, "an empty box");
    }
}

/// a row at rest that has had an answer; one in the tick of its coming counts as none, for no real clock stands still
pub(super) fn is_done<
    const W: usize,
    const D: bool,
    const B: bool,
    const F: bool,
    const S: bool,
>(
    run: &lent::Run<'_, W, D, B, F, S>,
    work: &lent::Work<'_, '_, W, D, B, F, S>,
    at: usize,
) -> bool {
    let row = work.kinds.0.rows.get(at).filter(|row| row.is_quiet());
    row.is_some_and(|row| row.seen != Some(run.clients.notes[at].came))
}

/// who has gone in this pass by our will: for want of memory one who holds some, for a stranger the longest at rest
pub(super) fn goes<const W: usize, const D: bool, const B: bool, const F: bool, const S: bool>(
    run: &mut lent::Run<'_, W, D, B, F, S>,
    work: &lent::Work<'_, '_, W, D, B, F, S>,
    before: &Before,
    owes: [bool; lent::ROWS],
) {
    if run.case.cut.is_wide() && !run.clients.knocks {
        return;
    }
    let ranks = work.host.purse.0.guests.ranks.borrow();
    for (at, note) in run.clients.notes.iter_mut().enumerate() {
        let guest = ranks.get(at).map_or(0, |rank| rank.turn);
        note.is_chosen |= guest != before.guests[at];
    }
    let rows = &work.kinds.0.rows;
    let had_turn = |at: usize| {
        let log = work.host.logs.get(run.clients.ids[at]);
        log.map(|log| log.turns) != before.turns[at]
    };
    let all = || (0..lent::ROWS).zip(before.rests);
    let stays = |at: usize| !had_turn(at) && is_done(run, work, at);
    let stay = all().filter_map(|(at, rest)| rest.flatten().filter(|_| stays(at)));
    let first = stay.min();
    // of its own will goes who has said its end and has all its answers
    let is_whole = |id: usize| {
        use crate::search::expect;
        let peer = &run.peers[id];
        let said = &run.case.scripts[id][..peer.sent];
        peer.ended && peer.got.len() == expect(id + 1, said, F).len()
    };
    let went = |&(at, rest): &(usize, Option<_>)| {
        rest.is_some() && !rows[at].is_open() && !is_whole(run.clients.ids[at])
    };
    let went: Vec<_> = all().filter(went).collect();
    for (at, rest) in went {
        let id = run.clients.ids[at];
        run.peers[id].hurt = true;
        if run.clients.notes[at].is_chosen {
            OVER[1].fetch_add(1, atomic::Ordering::Relaxed);
            continue;
        }
        if !run.clients.knocks {
            // the rest of an answer that the kernel did not take whole finds no room either
            assert!(owes[at], "{at} goes, holds nothing, and nobody waits");
            continue;
        }
        assert_ne!(
            before.turns[at],
            Some(0),
            "{at} goes, and has never been answered"
        );
        // every order of these scripts has two bytes
        let is_whole = !owes[at] && run.peers[id].sent.is_multiple_of(2);
        assert!(
            is_whole,
            "{at} goes for a stranger in the middle of an exchange"
        );
        let is_first = first.is_none_or(|first| rest.flatten().is_some_and(|rest| rest <= first));
        assert!(
            is_first,
            "{at} goes for a stranger, at rest since {rest:?}, and another since {first:?}"
        );
    }
}

/// every loan lies with an exchange, or with the rest of its answer; none is left when all have gone
pub(super) fn lends<const W: usize, const D: bool, const B: bool, const F: bool, const S: bool>(
    run: &lent::Run<'_, W, D, B, F, S>,
    work: &lent::Work<'_, '_, W, D, B, F, S>,
) {
    if run.case.cut.is_wide() {
        return;
    }
    let sums = &work.host.purse.0.sums;
    let rows = || work.kinds.0.rows.iter().filter_map(life::Row::seat);
    let held: u32 = rows().map(|seat| seat.keep.0.0.held.sum()).sum();
    let lent = sums.held[0].get() + sums.coming[0].get();
    // the rest of an answer owes what it lies in, at the most twice a page
    let rests = 8 * rows().filter(|seat| seat.guest.own.left.is_some()).count() as i64;
    let held = i64::from(held);
    assert!(
        (held..=held + rests).contains(&lent),
        "{lent} lent, {held} with exchanges, {rests} for the rests of answers"
    );
    let over = lent - sums.pool.get();
    let earned = i64::from(work.host.earned);
    assert!(
        over <= earned,
        "{over} beyond the pool, and {earned} have just come"
    );
    OVER[0].fetch_max(over.max(0) as usize, atomic::Ordering::Relaxed);
}

/// between two passes that have nothing to do an eighth is free, and of the half for gifts as well
pub(super) fn rests<const W: usize, const D: bool, const B: bool, const F: bool, const S: bool>(
    work: &lent::Work<'_, '_, W, D, B, F, S>,
) {
    let sums = &work.host.purse.0.sums;
    let pool = sums.pool.get();
    for (held, bound) in sums.held.iter().zip([pool, pool / 2]) {
        assert!(
            held.get() <= bound - bound / 8,
            "short of memory, and nobody goes"
        );
    }
}
