use crate::{
    conn,
    keep::Kept as _,
    log,
    post::{self, state},
    worker,
};
use dope::{queue, timer, wake};
use dope_sys::{kernel, ring};
use std::mem;

struct Door<'d, N, const PAGES: usize> {
    pool: queue::Pool<'d, conn::Gate<N>, PAGES>,
    armed: bool,
    /// the last receive failed, and none has stayed armed for `PAUSE` since
    is_deaf: bool,
    pause: timer::Due,
}

type Log<H> = <H as worker::Host>::Log;

pub struct Posts<'d, C: post::Courier<'d>, N, const PAGES: usize> {
    slot: queue::Slot<'d>,
    door: Door<'d, N, PAGES>,
    lane: queue::Lane<'d, conn::At<N>, post::Group<'d, N>>,
    courier: C,
    work: C::Work,
    state: state::State<'d, N>,
    due: timer::Due,
}

impl<'d, N: worker::Nat, const P: usize> Door<'d, N, P> {
    fn give(&mut self, page: post::Leaf<'d, N>) {
        if self.pool.give(page, 0).is_some() {
            kernel::raw::Native::invalid(format_args!("receive pool full"))
        }
    }

    fn rest(&mut self, now: timer::Tick) {
        use crate::keep::after;
        use dope::timer::Span;
        self.pause = after(now, Span::ms(10));
    }

    #[cold]
    fn fail<L: log::Log>(&mut self, cause: kernel::Error, now: timer::Tick) {
        self.rest(now);
        if !self.is_deaf {
            self.is_deaf = true;
            L::warn(format_args!("UDP: nothing can be received: {cause}"));
        }
    }

    #[cold]
    fn heal<L: log::Log>(&mut self) {
        self.is_deaf = false;
        self.pause = timer::Due::NONE;
        L::info(format_args!("UDP: receiving again"));
    }
}

impl<'d, C: post::Courier<'d>, N, const P: usize> worker::Wide for Posts<'d, C, N, P> {
    type Own = Posts<'d, C, worker::Zero, P>;
    const WIDTH: u8 = 1;
    const BELLS: wake::Size = wake::Size::of(1, C::Work::BITS);
    const NEED: u32 = 1;
}

impl<'d, C: post::Courier<'d>, N: worker::Nat, const P: usize> Posts<'d, C, N, P> {
    /// one row of bells
    const ROW: wake::Rows = N::BELL.rows(C::Work::BITS);

    pub(super) fn new<K: ring::raw::Kernel>(
        slot: queue::Slot<'d>,
        pages: (
            queue::Lane<'d, conn::Gate<N>, queue::Page<'d>>,
            impl Iterator<Item = post::Leaf<'d, N>>,
        ),
        sends: (
            queue::Lease<'d, conn::At<N>>,
            &'d mut [mem::MaybeUninit<post::Group<'d, N>>],
        ),
        courier: C,
        host: &mut C::Host,
        ring: &mut queue::Ring<'d, K>,
    ) -> Result<Self, kernel::Error> {
        use crate::{
            keep::Setup,
            post::state::{Blanks, Queue},
            worker::Wide,
        };
        use dope::queue::Group;
        use std::{collections::VecDeque, iter::repeat_with};
        const {
            assert!(C::RX > 0 && C::TX > 0 && C::UNITS > 0);
            assert!(N::BELL.after(Self::BELLS).fits());
        }
        let count = sends.1.len();
        if !(1..=255).contains(&count) {
            kernel::raw::Native::invalid(format_args!("sends {count}"))
        }
        let (lane, loans) = sends.0.lane(sends.1, repeat_with(|| Group::BLANK));
        let mut free = Vec::with_capacity(count);
        free.extend(loans);
        let mut door = Door {
            pool: queue::Pool::open(pages.0, ring)?,
            armed: false,
            is_deaf: false,
            pause: timer::Due::NONE,
        };
        let mut rows = Vec::new();
        for page in pages.1 {
            let index = door.pool.lane.index(&page) as usize;
            if index < P {
                use dope_sys::ring::HEAD;
                if page.size() < HEAD + C::RX {
                    kernel::raw::Native::invalid(format_args!("receive page {index}"))
                }
                door.give(page);
            } else {
                if page.size() != C::TX || index != P + rows.len() {
                    kernel::raw::Native::invalid(format_args!("send page {index}"))
                }
                rows.push(state::Place::Free(page));
            }
        }
        let given = door.pool.given();
        if given != P {
            kernel::raw::Native::invalid(format_args!("received {given} of {P} pages"))
        }
        C::Work::reserve(host, 1);
        let work = C::Work::make(host, &mut Setup::new());
        Ok(Self {
            slot,
            door,
            lane,
            due: courier.due(&work),
            courier,
            work,
            state: state::State {
                inbox: VecDeque::with_capacity(P),
                landed: false,
                home: Vec::with_capacity(P),
                blanks: Blanks::new(P, rows),
                queue: Queue::new(free),
                write: None,
            },
        })
    }

    fn accept(&mut self, packet: queue::Packet<'d, conn::Gate<N>>) {
        let page = packet.page;
        if let Ok(from) = packet.from
            && page.rest().len() <= C::RX
        {
            self.state.inbox.push_back((from, page));
            self.state.landed = true;
        } else {
            self.door.give(page);
        }
    }

    fn sent(
        &mut self,
        receipt: queue::Receipt<'_, 'd, conn::At<N>, queue::Packets>,
        host: &mut C::Host,
    ) {
        use dope_sys::ring::Packet;
        let (mut group, result, _) = self.lane.settle(receipt);
        self.state.queue.single |= matches!(result, Err(Packet::Device(_)));
        while let Some(page) = group.pop() {
            let index = self.door.pool.lane.index(&page) as usize;
            let Some(at) = index.checked_sub(P) else {
                self.door.give(page);
                continue;
            };
            let owner = page.owner;
            let blanks = &mut self.state.blanks;
            match &mut blanks.rows[at] {
                place @ state::Place::Away => *place = state::Place::Home(page),
                _ => {
                    blanks.put(at, page);
                    continue;
                }
            }
            if let Err(why) = result {
                use crate::post::{Held, Refused};
                let held = &Held(at as u32);
                let refused = Refused { owner, held, why };
                self.courier.refused(&mut self.work, host, refused);
                self.due = self.courier.due(&self.work);
            }
        }
        self.state.queue.free.push(group);
        self.state.landed |= self.state.queue.blocked;
    }

    fn submit<K: ring::raw::Kernel>(&mut self, ring: &mut queue::Ring<'d, K>) {
        while !self.state.queue.list.is_empty()
            && let Ok(slots) = ring.room::<queue::One>()
            && let Some((_, group)) = self.state.queue.list.pop_front()
        {
            let _ = group.submit::<queue::Packets, _>(slots, self.slot);
        }
    }

    fn run<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut C::Host,
        ring: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        use crate::{
            io::{Pass, Step, Units},
            post::{Wire, mail::Mail},
        };
        for part in bell.heard(Self::ROW, 0).filter(Option::is_some) {
            self.work.rung(part, host);
        }
        self.state.landed = false;
        self.state.queue.first = self.state.queue.list.len();
        self.state.queue.rights = 1;
        let mut wire = Wire {
            pass: Pass {
                now,
                bell,
                bells: Self::ROW,
                purse: self.courier.ranks(),
            },
            units: Units::new(C::UNITS),
            out: Mail {
                state: &mut self.state,
                lane: &self.door.pool.lane,
                empty: 0,
            },
        };
        let stop = loop {
            match wire.out.next(&mut wire.units) {
                Ok(Some((from, mut page))) => {
                    use crate::post::Packet;
                    let mut packet = Packet {
                        from,
                        page: &mut page,
                    };
                    let way = self
                        .courier
                        .packet(&mut self.work, host, &mut packet, &mut wire);
                    wire.out.leave(page, way);
                }
                Ok(None) => break None,
                Err(step) => break Some(step),
            }
        };
        wire.out.state.queue.rights -= 1;
        let turn = self.courier.turn(&mut self.work, host, &mut wire);
        let step = turn.err().or(stop);
        let mut pass = wire.pass;
        self.state.flush(&self.door.pool.lane);
        while let Some(page) = self.state.home.pop() {
            self.door.give(page);
        }
        // it may have named one of its rows
        pass.purse = self.courier.ranks();
        self.work.settle(host, &(&pass).into());
        self.due = self.courier.due(&self.work);
        self.state.queue.blocked = step == Some(Step::Room);
        if step == Some(Step::Spent) {
            bell.wake(N::BELL).wake();
        }
        self.submit(ring);
    }
}

impl<'d, C, N: worker::Nat, const P: usize> worker::Kinds<'d, N> for Posts<'d, C, N, P>
where
    C: post::Courier<'d, Host: worker::Host>,
{
    type Host = C::Host;

    fn land<R: ring::raw::Kernel>(
        &mut self,
        batch: &mut worker::Batch<'_, 'd, R>,
        now: timer::Tick,
        host: &mut C::Host,
        _: &'d wake::Bell,
    ) -> worker::Run {
        let mut run = worker::Run::None;
        loop {
            use dope::queue::Inbox;
            if let Some((receipt, _)) = batch.once::<conn::Gate<N>, Inbox>() {
                use dope::queue::Step;
                match self.door.pool.land(receipt).0 {
                    Step::More(packet) => self.accept(packet),
                    Step::Last(_, result) => {
                        use dope_sys::ring::Inbound;
                        self.door.armed = false;
                        if self.door.is_deaf && !matches!(result, Err(Inbound::Failed(_))) {
                            self.door.heal::<Log<C::Host>>();
                        }
                        match result {
                            Ok(Some(packet)) => self.accept(packet),
                            Ok(None) | Err(Inbound::Empty(_)) => {}
                            Err(Inbound::Failed(cause)) => {
                                self.door.fail::<Log<C::Host>>(cause, now);
                            }
                        }
                    }
                }
            } else if let Some((receipt, _)) = batch.once::<conn::At<N>, queue::Packets>() {
                self.sent(receipt, host);
            } else {
                return run;
            }
            run = worker::Run::Some;
        }
    }

    fn wake<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut C::Host,
        ring: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        let called = bell.within(Self::ROW, 0..1).is_ok() || self.state.landed;
        if called || self.courier.ranks().is_short() {
            self.run(now, host, ring, bell);
        }
    }

    fn sweep<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut C::Host,
        ring: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        if self.due.is_past(now) {
            let _ = bell.within(Self::ROW, 0..1);
            self.run(now, host, ring, bell);
        }
    }

    fn admit<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        _: &mut C::Host,
        ring: &mut queue::Ring<'d, K>,
        _: &'d wake::Bell,
    ) {
        let door = &mut self.door;
        if door.pause.is_past(now) {
            door.pause = timer::Due::NONE;
            if door.armed {
                door.heal::<Log<C::Host>>();
            }
        }
        if !door.armed
            && door.pool.given() != 0
            && door.pause.is_none()
            && let Ok(slots) = ring.room::<queue::One>()
        {
            let _ = door.pool.listen(slots, self.slot, 0);
            door.armed = true;
            if door.is_deaf {
                door.rest(now);
            }
        }
        self.submit(ring);
    }

    fn rest(&mut self, _: timer::Tick, _: &mut C::Host) -> timer::Due {
        if self.state.queue.list.is_empty() {
            self.due.min(self.door.pause)
        } else {
            timer::Due::PAST
        }
    }
}
