use crate::{
    conn::{self, life},
    house::{run, talk},
    worker,
};
use dope::{timer, wake};
use std::{fmt, hash};

/// the parts of a state by name, and one number for all of them
struct Parts {
    both: [hash::DefaultHasher; 2],
    /// for a loud path
    text: Option<String>,
}

impl Parts {
    fn add<T: hash::Hash + fmt::Debug>(&mut self, name: &str, part: T) {
        for hash in &mut self.both {
            part.hash(hash);
        }
        if let Some(text) = &mut self.text {
            use std::fmt::Write as _;
            write!(text, " {name} {part:?}").expect("a text");
        }
    }
}

/// what tells one state of the house from another; every age as far as it can still matter
pub(super) fn key<const F: bool>(run: &run::Run<'_, F>, work: &run::Work<'_, '_, F>) -> u128 {
    use crate::{
        house::Move,
        view::{self, hashes},
    };
    use dope_test::play::Kernel;
    let mut parts = Parts {
        both: hashes(),
        text: run.story.is_loud.then(String::new),
    };
    let (rows, now) = (&work.kinds, run.clock.now);
    parts.add("free", &rows.stock.free);
    for (at, row) in rows.rows.iter().enumerate() {
        parts.add("row", at);
        self::row(&mut parts, row, now);
        parts.add("due", age(rows.sweep.get(at), now));
        parts.add("heard", rows.round.pass.is_heard(row.spoke));
        parts.add("mute", row.spoke.word == 0);
    }
    let line = &rows.seats.lane.tally.line;
    parts.add("dry", line.rows.iter().map(|row| row.0).collect::<Vec<_>>());
    parts.add("over", line.over.iter().copied().collect::<Vec<_>>());
    parts.add(
        "after",
        line.after.iter().map(|row| row.0).collect::<Vec<_>>(),
    );
    for row in 0..run.story.game.rows {
        peer(&mut parts, run, work, row);
    }
    parts.add("pages", Kernel(&run.net).pages());
    parts.add("guest", (run.guest.asks, run.guest.rest));
    let bit = |one: &Move| Move::ALL.iter().position(|other| one == other);
    parts.add("landed", run.landed.iter().map(bit).collect::<Vec<_>>());
    if let Some(house) = &rows.stock.house {
        self::house(&mut parts, house, rows, now);
    }
    if let Some(text) = &parts.text {
        eprintln!("KEY{text}");
    }
    view::key(parts.both)
}

/// what the kernel has for a row
fn peer<const F: bool>(
    parts: &mut Parts,
    run: &run::Run<'_, F>,
    work: &run::Work<'_, '_, F>,
    row: usize,
) {
    use dope_test::play::What;
    let queue = run.peer(row);
    let is_rung = dope_test::Ear(work.bell).is_rung(row as u32);
    parts.add("bell", (is_rung, work.host.bells[row]));
    parts.add("hushed", !is_rung && is_hushed::<F>(work.bell, row as u32));
    parts.add("held", queue.held());
    parts.add("unread", (queue.unread(), run.ended[row]));
    let receive = queue.0.peek(What::Pick);
    parts.add("left", receive.map(|held| (held.stays, held.left)));
    let kinds = [
        What::Accept,
        What::Pick,
        What::Shut,
        What::End,
        What::Untaken,
    ];
    parts.add("flies", kinds.map(|what| queue.0.is_flying(what)));
}

/// whether a row has been rung and nobody can hear it yet
fn is_hushed<const F: bool>(bell: &wake::Bell, row: u32) -> bool {
    let bells = life::Row::<talk::Side<F>, worker::Zero>::BELLS;
    bell.loud(bells, row);
    let is_rung = dope_test::Ear(bell).is_rung(row);
    bell.hush(bells, row);
    is_rung
}

fn row<'d, const F: bool>(
    parts: &mut Parts,
    row: &life::Row<'d, talk::Side<F>, worker::Zero>,
    now: timer::Tick,
) {
    use crate::conn::{life::Stage, seat::pick::Rx};
    use std::mem::discriminant;
    parts.add("stage", discriminant(&row.stage));
    parts.add("mark", format!("{:?}", row.mark));
    parts.add("quiet", row.is_quiet());
    let wire = match &row.wire {
        Rx::Idle(next) => (0, Some(*next)),
        Rx::Soon(next) => (1, Some(*next)),
        Rx::Away(_) => (2, None),
        Rx::Ended => (3, None),
    };
    parts.add("wire", wire);
    if let Stage::Open(talk) = &row.stage {
        parts.add("phase", discriminant(&talk.phase));
        parts.add("due", age(talk.protocol.due, now));
    }
    let Some(seat) = row.seat() else {
        return;
    };
    let own = &seat.guest.own;
    parts.add("step", (own.step, own.gone));
    parts.add("wait", (own.wait, own.lost));
    parts.add("read", age(seat.guest.message.read, now));
    if let Some(left) = &own.left {
        use crate::conn::seat::pick::Tx;
        parts.add("kept", (left.came.text.len(), left.behind.len()));
        parts.add("tx", discriminant(&left.tx));
        if let Tx::Bytes(_, step, count) = left.tx {
            parts.add("sends", (step, count));
        }
    }
}

/// a due by its kind if it is out of reach, else by what is left of it
fn age(due: timer::Due, now: timer::Tick) -> u64 {
    use dope::timer::Span;
    const FAR: u64 = 100_000;
    match due.rest(now) {
        Span::NEVER => u64::MAX,
        rest if rest.get() > FAR => (rest.get() + FAR / 2) / FAR * FAR,
        rest => rest.get(),
    }
}

/// who sits, who stands, and since when
fn house<'d, const F: bool>(
    parts: &mut Parts,
    house: &life::House,
    rows: &conn::Conns<'d, talk::Side<F>, worker::Zero>,
    now: timer::Tick,
) {
    use crate::{
        conn::seat::Seats as _,
        house::{TICK, law::stands},
    };
    let most = 2 * TICK.get();
    let sat = |row: u32, word: u32, since: timer::Tick| {
        // a guest who has said nothing has the word 0, whoever was there before
        let is_last = word == rows.rows[row as usize].spoke.word;
        (row, (is_last, word == 0), now.since(since).get().min(most))
    };
    let (bank, chairs) = (&house.bank, &house.chairs);
    parts.add("bank", (bank.left, bank.most, bank.gifts, bank.wish));
    parts.add("calm", (house.calm, house.bare));
    parts.add("line", stands(house).collect::<Vec<_>>());
    let sits = chairs.sat.iter();
    parts.add(
        "sat",
        sits.map(|one| sat(one.row, one.word, one.since))
            .collect::<Vec<_>>(),
    );
    let asked = chairs.asked.iter();
    parts.add(
        "asked",
        asked
            .map(|one| sat(one.row, one.word, one.since))
            .collect::<Vec<_>>(),
    );
    let held = chairs.held.iter();
    let held = held.map(|(due, one)| (due.rest(now).get(), sat(one.row, one.word, one.since)));
    parts.add("held", held.collect::<Vec<_>>());
    let told = chairs.told.iter();
    let told = told.map(|(one, is_all)| (sat(one.row, one.word, one.since), *is_all));
    parts.add("told", told.collect::<Vec<_>>());
    // who is overdue goes the oldest first
    let sits = chairs.sat.iter().chain(&chairs.asked);
    let sits = sits.chain(chairs.held.iter().map(|(_, one)| one));
    let sits = sits.chain(chairs.told.iter().map(|(one, _)| one));
    let mut ages = sits.map(|one| (one.since, one.row)).collect::<Vec<_>>();
    ages.sort_unstable();
    parts.add("ages", ages.iter().map(|(_, row)| *row).collect::<Vec<_>>());
    parts.add("laid", rows.seats.laid());
    parts.add("look", house.due.rest(now).get().min(most));
}
