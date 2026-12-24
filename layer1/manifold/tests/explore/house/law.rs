//! what holds after each pass, whatever has happened
use crate::{
    conn::{life, seat::Seats as _},
    house::run,
};

/// what a seat pays for: an answer in the kernel, and one that waits for room there
const PRICE: u32 = 2;

/// what the kernel holds of ours, and may give us, is paid by seats
pub(super) fn holds<const F: bool>(run: &run::Run<'_, F>, work: &run::Work<'_, '_, F>) {
    use crate::view::once;
    let (game, ours, rows) = (run.story.game, run.ours(), &work.kinds);
    let laid = rows.seats.laid();
    let Some(house) = &rows.stock.house else {
        return;
    };
    let bank = &house.bank;
    let (all, paid): (u32, _) = (ours.iter().sum(), PRICE * (game.seats + bank.gifts));
    assert!(
        all <= paid,
        "{all} answers of ours are held, {paid} are paid"
    );
    let mut sum = bank.left;
    for (at, row) in rows.rows.iter().enumerate() {
        let sits = row.mark.contains(life::Mark::SITS);
        assert!(
            sits || ours[at] == 0,
            "the kernel holds an answer of row {at}, and it has no seat"
        );
        assert!(
            sits || !house.calm || !row.is_open(),
            "all is calm, and row {at} has no seat"
        );
        sum += u64::from(bank.paid[at]) + if sits { bank.seat } else { 0 };
        listed(house, row.mark, at as u32);
    }
    assert!(
        bank.left >= u64::from(laid) * bank.seat,
        "{laid} windows lie with the kernel, and {} are free",
        bank.left / bank.seat
    );
    assert!(
        !house.calm || house.line.is_empty() && laid >= house.cap,
        "all is calm with {} in the line, and {laid} windows of {}",
        house.line.own.len(),
        house.cap
    );
    assert_eq!(
        sum,
        game.house().size + u64::from(bank.gifts) * bank.seat,
        "a seat is lost, or counted twice"
    );
    assert!(
        game.gives || bank.gifts == 0,
        "the pool has no seat to give"
    );
    let line = &rows.seats.lane.tally.line;
    once("stand", stands(house));
    once("are slow", house.chairs.slow.iter().map(|(_, row)| *row));
    let reads = line.rows.iter().map(|(row, _)| *row);
    once("are read next", reads.chain(line.over.iter().copied()));
    once("are free", rows.stock.free.iter().copied());
}

/// who stands, the first first
pub(super) fn stands(house: &life::House) -> impl Iterator<Item = u32> {
    let line = &house.line;
    line.own.iter(&line.links).map(|(at, ())| at.number())
}

/// who sits is in one of the lists, or nobody would ever ask for its seat again
fn listed(house: &life::House, mark: life::Mark, row: u32) {
    let chairs = &house.chairs;
    let sat = chairs
        .sat
        .iter()
        .chain(chairs.held.iter().map(|(_, sat)| sat));
    let sat = sat.filter(|sat| sat.row == row).count();
    let asked = chairs
        .asked
        .iter()
        .chain(chairs.told.iter().map(|(sat, _)| sat));
    let asked = asked.filter(|sat| sat.row == row).count();
    let marks = [life::Mark::LISTED, life::Mark::ASKED].map(|bit| mark.contains(bit));
    assert_eq!(
        [sat + asked, asked],
        marks.map(usize::from),
        "row {row} is in the wrong list"
    );
    assert!(
        marks[0] || !mark.contains(life::Mark::SITS),
        "row {row} sits, and nobody will ask for its seat"
    );
    assert_eq!(
        mark.contains(life::Mark::STANDS),
        stands(house).any(|other| other == row),
        "row {row} has a place in the line and does not know it, or knows of one that it has not"
    );
}

/// nobody is here any more: each seat is back, and nobody is remembered
pub(super) fn rests<const F: bool>(run: &run::Run<'_, F>, work: &run::Work<'_, '_, F>) {
    let Some(house) = &work.kinds.stock.house else {
        return;
    };
    let bank = &house.bank;
    let paid: u32 = bank.paid.iter().sum();
    assert_eq!(
        bank.left + u64::from(paid),
        run.story.game.house().size,
        "all have gone, and a seat is out"
    );
    assert_eq!(
        (house.line.own.len(), house.bare, bank.gifts),
        (0, 0, 0),
        "all have gone, and somebody stands, or has a seat of the pool"
    );
}
