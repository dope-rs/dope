//! one way through a house, played by the real worker, and the laws after each pass
use crate::{
    chore,
    conn::{self, seat},
    house::{self, chance, hunt, key, talk},
    search, worker,
};
use dope::{queue, timer};
use dope_test::play;
use o3::proof::region;
use std::{cell, mem};

/// so late may a worker be awake again, in milliseconds
const LATE: u64 = 250;
/// ticks in which everybody has gone: one answer is taken in each, and there may be many
const AWAY: usize = 1_000;

pub(super) type Work<'r, 'd, const F: bool> =
    worker::Worker<'r, 'd, conn::Conns<'d, talk::Side<F>, worker::Zero>, play::Engine>;

/// what is played, and whether it is told
pub(super) struct Story<'a> {
    pub(super) game: house::Game,
    pub(super) path: &'a [house::Move],
    /// goes on by chance behind it
    pub(super) chance: Option<chance::Chance>,
    /// or with peers who do the same again and again, so many ticks at the most
    pub(super) hunt: Option<hunt::Hunt>,
    /// takes down what is played
    pub(super) walked: Option<&'a cell::RefCell<Vec<house::Move>>>,
    /// whether each pass is told
    pub(super) is_loud: bool,
}

impl Story<'_> {
    pub(super) const fn of(game: house::Game) -> Self {
        Self {
            game,
            path: &[],
            chance: None,
            hunt: None,
            walked: None,
            is_loud: false,
        }
    }
}

/// who has row 0: he takes whatever lies there for him
#[derive(Default)]
pub(super) struct Guest {
    /// he has asked and has no answer
    pub(super) asks: bool,
    /// the second half of his question is on the road
    pub(super) rest: bool,
    /// for how many ticks he has waited now, and at the most
    waits: usize,
    pub(super) longest: usize,
    goes: bool,
}

pub(super) struct Clock {
    pub(super) now: timer::Tick,
    /// when the worker wants to be awake
    until: timer::Due,
}

pub(super) struct Run<'a, const F: bool> {
    pub(super) story: Story<'a>,
    pub(super) net: play::Net,
    pub(super) guest: Guest,
    pub(super) clock: Clock,
    /// what has completed since the last pass, in order
    pub(super) landed: Vec<house::Move>,
    /// whose peer will send nothing more
    pub(super) ended: [bool; house::ROWS],
    /// who stood after the last step
    line: Vec<u32>,
    /// whether he may wait for ever: that is what is measured, or a rule is broken
    is_free: bool,
}

/// whether there is a guest on a row
fn is_here<const F: bool>(work: &Work<'_, '_, F>, row: usize) -> bool {
    use crate::conn::life::Stage;
    let row = work.kinds.rows.get(row);
    row.is_some_and(|row| !matches!(row.stage, Stage::Free | Stage::Await))
}

/// the slot of a row
pub(super) const fn slot(row: usize) -> u32 {
    row as u32 + 2
}

impl<const F: bool> queue::Start<play::Engine> for Run<'_, F> {
    type Store = search::Store;
    type Bed<'d>
        = (
        (
            [mem::MaybeUninit<queue::Cargo<'d, queue::Tag<0>, seat::Out<&'d [u8]>>>; house::ROWS],
            [mem::MaybeUninit<queue::Load<&'d [u8]>>; 2 * house::WINDOWS],
        ),
        [mem::MaybeUninit<queue::Peer>; house::ROWS],
    )
    where
        Self: 'd;
    type Out = crate::house::Told;

    fn start<'d>(
        mut self,
        ring: &mut queue::Ring<'d, play::Engine>,
        _: region::Sprout<'d, ()>,
        ([side, ..], bell, pool): &'d mut Self::Store,
        ((slow, loads), peers): &'d mut Self::Bed<'d>,
    ) -> crate::house::Told
    where
        Self: 'd,
    {
        use crate::{
            conn::{Listen, seat::Windows},
            house::talk::{Talk, Town},
            rows::Space,
        };
        let game = self.story.game;
        for bit in 0..house::ROWS as u32 {
            use dope_test::Ear;
            Ear(bell).hush(bit);
        }
        let port = ring.files(1).expect("port").at(0);
        let bells = [false; house::ROWS];
        let words = game.words;
        let mut host = Town { bells, words };
        let leases = (
            ring.lease().expect("pages"),
            ring.lease().expect("slow"),
            ring.lease().expect("fast"),
        );
        let slow = &mut slow[..game.rows];
        let seats = Windows::<Talk<F>, _, { house::WINDOWS }>::new(side, leases, slow, loads, ring);
        let count = game.rows as u32;
        let kinds = conn::Conns::new(
            count,
            seats.expect("pick"),
            ring.files(count).expect("rows"),
            (ring.lease().expect("gate"), &mut peers[..game.rows]),
            Listen::new([(port, 1)], Space, &*pool),
            &mut host,
        );
        let mut work = worker::Worker {
            ring,
            bell,
            kinds,
            host,
        };
        for row in 0..game.rows {
            play::Queue(self.net.at(slot(row))).begin();
        }
        if game.broken == house::Broken::Lies {
            play::Kernel(&self.net).lie();
        }
        self.settle(&mut work);
        while self.come() != 0 {
            self.settle(&mut work);
        }
        for &action in self.story.path {
            if self.can_be(action, &work) {
                self.act(action, &mut work);
            }
        }
        let mut told = self.told(&work);
        if let Some(chance) = self.story.chance.take() {
            chance.live(&mut self, &mut work);
        }
        if let Some(hunt) = self.story.hunt.take() {
            hunt.live(&mut self, &mut work);
        }
        told.passes = self.guest.longest;
        self.leave(&mut work);
        told
    }
}

impl<'a, const F: bool> Run<'a, F> {
    pub(super) fn new(story: Story<'a>) -> Self {
        Self {
            is_free: story.hunt.is_some() || story.game.broken != house::Broken::Nothing,
            story,
            net: play::Net::new(),
            guest: Guest::default(),
            clock: Clock {
                now: dope_test::Clock::tick(0),
                until: timer::Due::NONE,
            },
            landed: Vec::new(),
            ended: [false; house::ROWS],
            line: Vec::new(),
        }
    }

    pub(super) fn peer(&self, row: usize) -> play::Queue<'_> {
        play::Queue(self.net.at(slot(row)))
    }

    /// whoever has been cut comes again at once, as a stranger; returns how many
    fn come(&mut self) -> usize {
        let mut count = 0;
        for row in 0..self.story.game.rows {
            let line = self.net.at(slot(row));
            if line.is_flying(play::What::Accept) {
                let from = self.story.game.stays.then_some(([127, 0, 0, 1], 2).into());
                line.come(from);
                play::Queue(line).begin();
                self.ended[row] = false;
                count += 1;
            }
        }
        count
    }

    pub(super) fn act(&mut self, action: house::Move, work: &mut Work<'_, '_, F>) {
        if self.story.is_loud {
            key::key(self, work);
            eprintln!("{action:?}");
        }
        if let Some(walked) = self.story.walked {
            walked.borrow_mut().push(action);
        }
        let kernel = play::Kernel(&self.net);
        let told = kernel.told();
        let line = self.peer(action.row());
        match action {
            house::Move::Pass => return self.pass(work),
            house::Move::Asks | house::Move::Whole(_) => line.0.say(b"??"),
            house::Move::Begins | house::Move::Half(_) => line.0.say(b"?"),
            house::Move::Rings(row) => {
                use crate::conn::life::Row;
                work.host.bells[usize::from(row)] = true;
                let bells = Row::<talk::Side<F>, worker::Zero>::BELLS;
                work.bell.wake(bells.at(row.into())).wake();
            }
            house::Move::Takes(_) => line.takes(0),
            house::Move::Sips(_) => line.takes(1),
            house::Move::Ends(row) => {
                line.0.hush();
                self.ended[usize::from(row)] = true;
            }
        }
        if kernel.told() != told {
            self.landed.push(action);
        }
        match action {
            house::Move::Asks | house::Move::Begins => {
                (self.guest.asks, self.guest.rest) = (true, action == house::Move::Begins);
            }
            house::Move::Takes(row) | house::Move::Sips(row)
                if self.story.game.broken == house::Broken::Patient =>
            {
                self.renews(row, work);
            }
            _ => {}
        }
    }

    /// the guest takes what lies there, a tick goes by, and the worker is awake whenever it wants to be
    fn pass(&mut self, work: &mut Work<'_, '_, F>) {
        self.landed.clear();
        self.come();
        let guest = self.peer(0);
        guest.takes(0);
        // his second half comes when the first has been read
        if self.guest.rest && guest.unread() == 0 {
            guest.0.say(b"?");
            self.guest.rest = false;
        }
        self.tick(work);
        let (waits, bound) = (self.guest.waits + 1, self.story.game.bound());
        self.guest.waits = if self.has_wish(work) { waits } else { 0 };
        self.guest.longest = self.guest.longest.max(self.guest.waits);
        assert!(
            self.guest.waits <= bound || self.is_free,
            "the guest waits for {waits} ticks, {bound} at the most"
        );
    }

    fn tick(&mut self, work: &mut Work<'_, '_, F>) {
        use crate::house::TICK;
        let end = dope_test::Clock::end(self.clock.now, TICK);
        loop {
            use dope::timer::Span;
            self.settle(work);
            let left = end.since(self.clock.now);
            let mut rest = self.clock.until.rest(self.clock.now).min(left);
            if self.story.game.late {
                // or the age of each row would be a number of its own
                rest = Span::ms(rest.get().next_multiple_of(LATE)).min(left);
            }
            if rest == Span::ZERO {
                return;
            }
            self.clock.now = dope_test::Clock::end(self.clock.now, rest);
        }
    }

    /// passes until nothing is left to do in this moment, and the laws behind each of them
    fn settle(&mut self, work: &mut Work<'_, '_, F>) {
        let now = self.clock.now;
        if self.net.is_told() {
            work.ring.enter(now, timer::Due::PAST);
        }
        for _ in 0..200 {
            use crate::house::law::holds;
            use std::ops::ControlFlow;
            let mut idle = chore::Idle::NEW;
            let ControlFlow::Continue(until) = work.step(now, &mut idle).expect("step");
            if self.story.game.broken == house::Broken::Last {
                self.turns(work);
            }
            work.ring.enter(now, timer::Due::PAST);
            self.clock.until = until;
            if self.story.is_loud {
                use crate::view::borrows;
                let rows = borrows(&work.kinds, now).join("\n    ");
                eprintln!("  {}\n    {rows}", self.net.trace().join("\n  "));
                key::key(self, work);
            }
            self.hear();
            holds(self, work);
            if self.net.is_told() {
                work.ring.enter(now, timer::Due::PAST);
            } else if !until.is_past(now) {
                use dope::queue::Zero;
                let mut batch = work.ring.batch::<Zero>();
                if batch.front().is_none() && batch.handed().is_some() {
                    return;
                }
            }
        }
        panic!("never rests");
    }

    /// a broken rule: whoever has come to stand in the last step goes before all others
    fn turns(&mut self, work: &mut Work<'_, '_, F>) {
        if let Some(house) = &mut work.kinds.stock.house {
            use crate::house::law::stands;
            let new = stands(house).filter(|row| !self.line.contains(row));
            for _ in 0..new.count() {
                let line = &mut house.line;
                let last = line.own.back().expect("a row that stands");
                line.own.remove(&mut line.links, last);
                line.own.push_front(&mut line.links, last);
            }
            self.line = stands(house).collect();
        }
    }

    /// a broken rule: whose peer takes a byte has all his time again
    fn renews(&self, row: u8, work: &mut Work<'_, '_, F>) {
        if let Some(house) = &mut work.kinds.stock.house {
            let row = u32::from(row);
            let chairs = &mut house.chairs;
            chairs.slow.retain(|(_, slow)| *slow != row);
            let held = chairs.held.iter_mut().map(|(_, sat)| sat);
            let told = chairs.told.iter_mut().map(|(sat, _)| sat);
            let sits = chairs.sat.iter_mut().chain(&mut chairs.asked);
            let sits = sits.chain(held).chain(told);
            for sat in sits.filter(|sat| sat.row == row) {
                sat.since = self.clock.now;
            }
        }
    }
}

/// what the kernel has seen, and the end
impl<const F: bool> Run<'_, F> {
    /// what the kernel has taken for the guest, and whether anybody has cut him
    fn hear(&mut self) {
        for (at, seen) in self.net.seen() {
            use dope_test::play::Seen;
            let Seen::Asks(what) = seen else {
                continue;
            };
            let is_cut = matches!(
                what,
                play::What::Reset | play::What::Close | play::What::End | play::What::Shut
            );
            assert!(
                at != slot(0) || !is_cut || self.guest.goes,
                "the guest is cut, and he takes his answers"
            );
        }
        for row in 0..self.story.game.rows {
            use crate::house::SIZE;
            let got = self.net.at(slot(row)).got();
            assert!(got.len().is_multiple_of(SIZE), "half an answer");
            if row == 0 && got.chunks(SIZE).any(|says| says[0] & 1 != 0) {
                self.guest.asks = false;
            }
        }
    }

    /// answers of ours by row: in the kernel, and one that waits for room there
    pub(super) fn ours(&self) -> [u32; house::ROWS] {
        use std::array::from_fn;
        from_fn(|row| {
            let (held, waits) = self.peer(row).held();
            u32::from(held != 0) + u32::from(waits)
        })
    }

    /// everybody ends its side and takes what lies there: each seat comes back, and nobody is remembered
    fn leave(&mut self, work: &mut Work<'_, '_, F>) {
        self.guest.goes = true;
        let rows = 0..self.story.game.rows;
        for row in rows.clone().filter(|row| !self.ended[*row]) {
            self.peer(row).0.hush();
        }
        for _ in 0..AWAY {
            if !rows.clone().any(|row| is_here(work, row)) {
                use crate::house::law::rests;
                // what was asked and said last is heard in the next tick
                self.tick(work);
                self.tick(work);
                return rests(self, work);
            }
            rows.clone().for_each(|row| self.peer(row).takes(0));
            self.tick(work);
        }
        panic!("somebody never goes");
    }
}

/// what may come next
impl<const F: bool> Run<'_, F> {
    pub(super) fn next(&self, work: &Work<'_, '_, F>) -> house::Moves {
        let mut next = 0;
        for (bit, action) in house::Move::ALL.iter().enumerate() {
            if self.can_be(*action, work) {
                next |= 1 << bit;
            }
        }
        next
    }

    pub(super) fn can_be(&self, action: house::Move, work: &Work<'_, '_, F>) -> bool {
        if action.row() >= self.story.game.rows {
            return false;
        }
        let line = self.peer(action.row());
        let (held, _) = line.held();
        // one landing for each row between two passes; what nobody receives may come in halves
        let has_come = self.landed.iter().any(|one| one.comes() == action.comes());
        let can_send = !has_come && !self.ended[action.row()];
        let peers = self.story.game.peers;
        match action {
            house::Move::Pass => true,
            // he wants something new when he has all that he wanted
            house::Move::Asks | house::Move::Begins | house::Move::Rings(0) => {
                !self.has_wish(work) && held == 0
            }
            house::Move::Rings(row) => !work.host.bells[usize::from(row)],
            house::Move::Half(_) => peers.halves && can_send && line.unread() < 2,
            house::Move::Whole(_) => can_send && line.unread() < 1,
            house::Move::Takes(_) => held >= 1,
            house::Move::Sips(_) => peers.sips && held >= 2,
            house::Move::Ends(_) => peers.ends && can_send && is_here(work, action.row()),
        }
    }

    /// whether the guest waits for something of ours
    pub(super) fn has_wish(&self, work: &Work<'_, '_, F>) -> bool {
        let (_, stands) = self.peer(0).held();
        self.guest.asks || self.guest.rest || stands || work.host.bells[0]
    }

    fn told(&self, work: &Work<'_, '_, F>) -> crate::house::Told {
        let house = work.kinds.stock.house.as_ref();
        let gifts = house.map_or(0, |house| house.bank.gifts);
        crate::house::Told {
            key: key::key(self, work),
            next: self.next(work),
            waits: self.has_wish(work),
            held: [self.ours().iter().sum(), gifts],
            passes: 0,
        }
    }
}
