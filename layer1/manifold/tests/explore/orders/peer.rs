use crate::{desk, orders};
use dope::timer;
use dope_test::play;

#[derive(Clone, Copy, Default, Debug)]
pub(super) struct Job {
    pub(super) id: u8,
    pub(super) group: u8,
    pub(super) pin: bool,
    pub(super) lane: Option<u8>,
    pub(super) seen: orders::Seen,
    pub(super) bytes: Bytes,
    pub(super) lost: Option<orders::Fault>,
}

#[derive(Clone, Copy, Default, Debug)]
pub(super) struct Bytes {
    pub(super) landed: u8,
    pub(super) read: u8,
    pub(super) last: u8,
}

#[derive(Default)]
pub(super) struct Far {
    pub(super) peer: Option<u8>,
    pub(super) begun: Option<timer::Tick>,
    pub(super) up: bool,
    pub(super) proven: bool,
    pub(super) wire: Vec<u8>,
    pub(super) holder: Option<u8>,
    pub(super) dirty: bool,
}

#[derive(Default)]
pub(super) struct Flow {
    pub(super) next: u8,
    pub(super) pair: bool,
    pub(super) phase: u8,
    pub(super) more: bool,
    pub(super) upload: Option<orders::Event>,
    pub(super) split: bool,
    pub(super) gone: [bool; 2],
}

pub(super) struct State {
    pub(super) left: orders::Budget,
    pub(super) net: play::Net,
    pub(super) asks: [Job; 5],
    pub(super) far: [Far; 2],
    pub(super) now: timer::Tick,
    pub(super) outage: [Option<desk::Outage>; 3],
    pub(super) pause: [timer::Due; 3],
    pub(super) flow: Flow,
}

impl State {
    pub(super) fn new(left: orders::Budget, net: play::Net) -> Self {
        use dope_test::Clock;
        Self {
            left,
            net,
            asks: [Job::default(); 5],
            far: Default::default(),
            now: Clock::tick(0),
            outage: [const { None }; 3],
            pause: [timer::Due::NONE; 3],
            flow: Flow {
                next: 1,
                ..Flow::default()
            },
        }
    }

    pub(super) fn slot(&self, lane: u8) -> u32 {
        2 + self.left.rows() + u32::from(lane)
    }

    pub(super) fn is_late(&self, at: usize) -> bool {
        let due = self.pause[at];
        !due.is_none() && !due.is_past(self.now)
    }

    pub(super) fn events(&self) -> Vec<orders::Event> {
        use crate::orders::{
            Event::{
                Again, Answer, Ask, Clean, Come, Die, Empty, Fail, Feed, Fin, Free, Keep, Late,
                More, Next, Note, On, Pair, Part, Pin, Quit, Read, Take, Time,
            },
            Seen::{Busy, Done, Held, Idle},
        };
        let mut events = Vec::new();
        let b = self.left;
        let all = b.mode == orders::Mode::All;
        if all {
            if !self.flow.pair && !self.flow.gone[0] {
                events.push(Pair);
            }
            if !self.flow.gone[1] {
                match self.flow.phase {
                    0 => events.push(Note),
                    1 => events.push(Keep),
                    2 if self.far[0].holder == Some(1) => events.push(On),
                    _ => {}
                }
            }
            if b.once.empty {
                events.push(Empty);
            }
            for who in 0..2 {
                if !self.flow.gone[who as usize]
                    && self
                        .asks
                        .iter()
                        .enumerate()
                        .any(|(at, a)| orders::owner(at as u8) == who && a.seen != Idle)
                {
                    if b.once.late {
                        events.push(Late(who));
                    }
                    if b.once.leave {
                        events.push(Quit(who));
                    }
                }
            }
        }
        for (at, a) in self.asks.iter().enumerate() {
            let who = at as u8;
            match a.seen {
                Idle if who < 3 && b.asks > 0 => {
                    events.push(Ask(who, 0));
                    if b.mode == orders::Mode::Plain {
                        events.push(Ask(who, 1));
                    }
                    if b.pins > 0 {
                        events.push(Pin(who));
                    }
                }
                Idle => continue,
                Held => {
                    if b.asks > 0 {
                        events.push(Next(who));
                    }
                    if !all || self.asks[4].seen == Idle && self.flow.phase == 3 {
                        events.push(Free(who));
                    }
                }
                Busy if a.bytes.landed > a.bytes.read && b.mode != orders::Mode::Plain => {
                    events.push(Read(who));
                }
                Busy => {}
                Done(r) => {
                    events.push(Take(who));
                    if all && r.is_ok() && a.bytes.read == 0 {
                        events.push(Read(who));
                    }
                    if a.lost.is_some() {
                        events.push(Free(who));
                    }
                    if a.pin
                        && b.asks > 0
                        && a.lost.is_none()
                        && self.far.iter().any(|f| f.holder == Some(who))
                    {
                        events.push(Next(who));
                    }
                }
            }
            if !all {
                events.push(Quit(who));
            }
        }
        if all
            && !self.flow.more
            && self.asks[3].bytes.read == 2
            && self.asks[3].seen == Busy
            && self.asks[0].seen == Idle
        {
            match self.flow.upload {
                None => events.push(if b.once.upload { Feed } else { More }),
                Some(Feed) => events.push(Fin),
                _ => {}
            }
        }
        for (i, far) in self.far.iter().enumerate() {
            if far.peer.is_none() {
                continue;
            }
            let lane = i as u8;
            if !far.up {
                events.push(Come(lane));
            } else if let Some(&id) = far.wire.first() {
                if id == 0 {
                    events.push(Clean(lane));
                } else {
                    if all {
                        let split = self.flow.split;
                        for n in if split { 1..=7 } else { 3..=8 } {
                            events.push(Answer(lane, n));
                        }
                    } else {
                        events.push(Answer(lane, 1));
                    }
                    if b.parts > 0 && !self.flow.split {
                        events.push(Part(lane));
                    }
                    if b.fails > 0 {
                        events.push(Fail(lane));
                    }
                    if b.once.again {
                        events.push(Again(false));
                        if far.wire.len() > 1 {
                            events.push(Again(true));
                        }
                    }
                }
            }
            if b.ends > 0 {
                events.push(Die(lane));
            }
        }
        if (0..3).any(|i| self.is_late(i)) {
            events.push(Time);
        }
        events
    }

    /// the peer where the lanes of a group are
    pub(super) fn site(&self, group: u8) -> Option<u8> {
        let mut peers = self.far.iter().filter_map(|far| far.peer);
        peers.find(|&peer| u8::from(peer == 2) == group)
    }

    pub(super) fn allows(&self, group: u8) -> bool {
        match (self.site(group), group) {
            (Some(peer), _) => !self.is_late(peer.into()),
            (None, 0) => !self.is_late(0) || !self.is_late(1),
            (None, _) => !self.is_late(2),
        }
    }

    pub(super) fn die(&mut self, i: u8) {
        use crate::orders::Seen::{Busy, Done, Held};
        use dope_test::play::What;
        use std::mem::take;
        let far = take(&mut self.far[i as usize]);
        self.flow.split = false;
        self.left.ends -= 1;
        let code = 101 + self.left.ends as i32;
        self.net
            .at(self.slot(i))
            .fail(if far.up { What::Recv } else { What::Connect }, code);
        let peer = far.peer.expect("live") as usize;
        let begun = far.begun.expect("dialed");
        let group = u8::from(peer == 2);
        if !far.proven && self.outage[peer].is_none() {
            use crate::search::salt;
            let share = salt().hash(&(u32::from(group), (peer as u32) % 2, begun.ns()));
            self.outage[peer] = Some(desk::Outage::new(begun, share as u32));
        }
        if let Some(o) = &self.outage[peer] {
            use crate::{desk::Pool, orders::Users};
            self.pause[peer] = o.next(Users::RETRY, begun);
        }
        let hope = self.allows(group)
            || self
                .far
                .iter()
                .any(|f| f.peer.is_some_and(|p| u8::from(p == 2) == group));
        let fault = orders::Fault::Native(code);
        for (who, a) in self.asks.iter_mut().enumerate() {
            let held = far.holder == Some(who as u8);
            if a.seen == Busy
                && (a.lane == Some(i)
                    || who == 4 && far.holder == Some(1)
                    || a.lane.is_none() && a.group == group && !hope)
                || held && a.seen == Held
            {
                a.seen = Done(Err(fault));
            } else if held {
                a.lost = Some(fault);
            }
        }
    }

    pub(super) fn reply(&mut self, i: u8, event: orders::Event) {
        use crate::orders::{
            Event::{Again, Answer, Clean, Fail, Part},
            Seen::{Busy, Done},
        };
        let far = &mut self.far[i as usize];
        let mut bytes = Vec::new();
        let all = self.left.mode == orders::Mode::All;
        if matches!(event, Again(_)) {
            self.left.once.again = false;
        }
        if matches!(event, Part(_)) {
            self.left.parts -= 1;
        }
        if matches!(event, Fail(_)) {
            self.left.fails -= 1;
        }
        if !far.proven {
            far.proven = true;
            self.pause[far.peer.expect("live") as usize] = timer::Due::NONE;
        }
        loop {
            let id = if matches!(event, Part(_)) {
                far.wire[0]
            } else {
                far.wire.remove(0)
            };
            let found = self
                .asks
                .iter_mut()
                .enumerate()
                .find(|(_, a)| a.id == id && a.seen == Busy);
            match event {
                Clean(_) => bytes.push(0),
                Again(_) => {
                    bytes.push(2);
                    if let Some((_, a)) = found {
                        a.seen = Done(Err(if a.bytes.read > 0 {
                            orders::Fault::Lost
                        } else {
                            orders::Fault::Back
                        }));
                    }
                }
                Fail(_) => {
                    bytes.push(1);
                    if let Some((_, a)) = found {
                        a.seen = Done(Err(orders::Fault::Fail));
                    }
                }
                _ => {
                    let done = matches!(event, Answer(..));
                    let n = match event {
                        Answer(_, n) => n,
                        _ if all => 2,
                        _ => 1,
                    };
                    let from = found.as_ref().map_or(0, |(_, a)| a.bytes.landed);
                    bytes.extend((0..n).map(|at| id * 16 + from + at + 128 * u8::from(done)));
                    self.flow.split = all && !done;
                    if let Some((who, a)) = found {
                        let limit = if !all {
                            2
                        } else if who == 3 && self.flow.more {
                            9
                        } else {
                            3
                        };
                        if from + n > limit {
                            a.seen = Done(Err(orders::Fault::Long));
                        } else {
                            a.bytes.landed += n;
                            if done {
                                a.bytes.last = n;
                                a.seen = Done(Ok(id));
                            }
                        }
                    }
                }
            }
            if event != Again(true) || far.wire.is_empty() {
                break;
            }
        }
        self.net.at(self.slot(i)).bytes(&bytes);
    }

    pub(super) fn ask(
        &mut self,
        event: orders::Event,
        site: &mut orders::Site<'_, '_>,
        expected: &mut Vec<u8>,
    ) {
        use crate::orders::{
            Event::{
                Ask, Feed, Fin, Free, Keep, Late, More, Next, Note, On, Pair, Pin, Quit, Read, Take,
            },
            Seen::{Busy, Done, Held, Idle},
        };
        let who = match event {
            Pair => 0,
            Note | Keep => 1,
            On => 4,
            More | Feed | Fin => 3,
            Ask(w, _) | Next(w) | Pin(w) | Take(w) | Read(w) | Free(w) | Quit(w) | Late(w) => w,
            _ => panic!(),
        };
        let row = orders::owner(who);
        let a = &mut self.asks[who as usize];
        if matches!(event, Read(_) | Take(_) | Free(_) | Next(_)) && !matches!(a.seen, Done(Err(_)))
        {
            let end = if matches!(event, Read(_)) && a.bytes.last != 0 {
                1
            } else {
                a.bytes.landed
            };
            expected
                .extend((a.bytes.read..end).map(|at| {
                    16 * a.id + at + 128 * u8::from(at >= a.bytes.landed - a.bytes.last)
                }));
            a.bytes.read = end;
        }
        let id = match event {
            Pair => 1,
            Note | Keep => 3,
            On => 4,
            _ => self.flow.next,
        };
        let ask = Job {
            id,
            seen: Busy,
            ..Default::default()
        };
        match event {
            Pair => {
                self.flow.pair = true;
                *a = ask;
                self.asks[3] = Job { id: 2, ..ask };
            }
            Note => self.flow.phase = 1,
            Keep => {
                self.flow.phase = 2;
                *a = Job { pin: true, ..ask };
            }
            On => {
                self.flow.phase = 3;
                *a = ask;
            }
            More => self.flow.more = true,
            Feed | Fin => self.flow.upload = Some(event),
            Ask(..) | Pin(_) | Next(_) => {
                self.flow.next += 1;
                self.left.asks -= 1;
                if matches!(event, Pin(_)) {
                    self.left.pins -= 1;
                }
                *a = Job {
                    pin: matches!(event, Pin(_)),
                    group: match event {
                        Ask(_, g) => g,
                        _ => 0,
                    },
                    ..ask
                };
            }
            Take(_) => {
                let seen = if let Some(f) = a.lost {
                    Done(Err(f))
                } else if self.far.iter().any(|f| f.holder == Some(who)) {
                    Held
                } else {
                    Idle
                };
                *a = Job {
                    seen,
                    ..Default::default()
                };
            }
            Quit(_) | Late(_) | Free(_) => {
                *a = Job::default();
                if self.left.mode == orders::Mode::All && !matches!(event, Free(_)) {
                    self.flow.gone[row as usize] = true;
                    self.asks[3 + row as usize] = Job::default();
                    if matches!(event, Quit(_)) {
                        self.left.once.leave = false;
                    }
                }
                for f in &mut self.far {
                    if f.holder == Some(who) {
                        f.holder = None;
                        f.dirty = true;
                    }
                }
            }
            Read(_) => {}
            _ => panic!(),
        }
        if let Late(i) = event {
            use crate::conn::life::Event;
            self.left.once.late = false;
            site.host.seen[i as usize] = Idle;
            site.host.seen[3 + i as usize] = Idle;
            site.kinds.0.step(
                i.into(),
                Event::Late,
                self.now,
                &mut site.host,
                site.bell,
                site.ring.room().expect("deadline"),
            );
        } else {
            site.host.act = Some((who, event, id));
            site.host.wakes[row as usize].expect("wake").wake();
        }
    }
}
