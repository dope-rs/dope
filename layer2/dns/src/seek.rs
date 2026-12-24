use crate::{lane, wire};
use dope::{timer, wake};
use dope_manifold::{chore, desk};
use std::{convert, num, ops, time};

const FLOOR: u64 = 1_000;
const CAP: u64 = 60_000;
const GRACE: u64 = 3_600_000;
const DELAY: timer::Span = timer::Span::ms(50);
const ALONE: timer::Span = lane::ANSWER;
const LAW: desk::Retry = desk::Retry::new(timer::Span::ms(250), timer::Span::ms(30_000));

/// keeps one name resolved, asking again when its answer expires
pub struct Seek<'d, H: crate::Hear<'d, I>, I = ()> {
    target: crate::Target,
    key: H::Key,
    sides: [Side; 2],
    plan: Plan,
    news: timer::Due,
    state: State,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum State {
    Fine,
    Stale,
    Gone,
}

/// the A or AAAA half of a lookup
struct Side {
    kind: wire::Kind,
    server: Option<usize>,
    known: Option<Known>,
    fault: Option<crate::Fault>,
}

struct Known {
    half: wire::Half,
    gone: timer::Due,
}

struct Plan {
    begin: Option<timer::Tick>,
    next: timer::Due,
    floor: timer::Due,
    outage: Option<desk::Outage>,
}

impl Side {
    fn new(kind: wire::Kind) -> Self {
        Self {
            kind,
            server: None,
            known: None,
            fault: None,
        }
    }
}

impl Known {
    fn new(half: wire::Half, now: timer::Tick) -> Self {
        let mut known = Self {
            half,
            gone: timer::Due::NONE,
        };
        known.gone = now.after(timer::Span::ms(known.life() + GRACE));
        known
    }

    fn life(&self) -> u64 {
        (u64::from(self.half.ttl) * 1_000).clamp(FLOOR, CAP)
    }
}

impl Plan {
    const BLANK: Self = Self {
        begin: None,
        next: timer::Due::NONE,
        floor: timer::Due::NONE,
        outage: None,
    };

    fn is_due(&self, now: timer::Tick) -> bool {
        self.next.is_none() || self.next.is_past(now)
    }

    fn hint(&mut self) {
        self.next = self.next.min(self.floor);
    }

    fn rest(&mut self, life: Option<u64>, begin: timer::Tick, now: timer::Tick) {
        self.next = if let Some(life) = life {
            self.outage = None;
            now.after(timer::Span::ms(life))
        } else {
            let outage = desk::Outage::new(begin, begin.ns() as u32);
            self.outage.get_or_insert(outage).next(LAW, begin)
        };
        self.floor = now.after(timer::Span::ms(FLOOR));
    }
}

impl<'d, H: crate::Hear<'d, I>, I> Seek<'d, H, I> {
    pub fn new(target: crate::Target, key: H::Key) -> Self {
        Self {
            target,
            key,
            sides: [Side::new(wire::Kind::Four), Side::new(wire::Kind::Six)],
            plan: Plan::BLANK,
            news: timer::Due::NONE,
            state: State::Fine,
        }
    }

    fn known(&self) -> impl Iterator<Item = &Known> {
        self.sides.iter().filter_map(|half| half.known.as_ref())
    }

    fn is_idle(&self) -> bool {
        self.sides.iter().all(|half| half.server.is_none())
    }

    fn read(
        &mut self,
        waits: &mut [desk::Wait<'d, crate::Lookup<H::Path>, I>],
        host: &mut H,
        now: timer::Tick,
    ) {
        let mut news = false;
        for (half, wait) in self.sides.iter_mut().zip(waits) {
            let late = half.known.take_if(|known| known.gone.is_past(now));
            news |= late.is_some();
            let desk::Look::Done(&answer, busy) = wait.look(host.desk()) else {
                continue;
            };
            busy.end();
            let server = half.server.take();
            half.fault = answer.err();
            match answer {
                Ok(ips) => {
                    half.known = Some(Known::new(ips, now));
                    news = true;
                }
                Err(fault) if fault.is_final() => news |= half.known.take().is_some(),
                Err(_) => {
                    let next = server.map(|server| server + 1);
                    half.server = next.filter(|next| host.desk().group(*next).is_some());
                }
            }
        }
        if news {
            let [four, _] = &self.sides;
            let wait = if four.known.is_some() { DELAY } else { ALONE };
            self.news = now.after(wait);
        }
    }

    fn found(&self, host: &mut H, port: num::NonZero<u16>, now: timer::Tick, wake: wake::Wake<'d>) {
        use dope_manifold::desk::PEERS;
        use o3::store::vector::{Borne, Copied};
        let mut peers = Borne::<_, u8, PEERS, Copied>::blank();
        let (mut over, mut ttl) = (0, u32::MAX);
        for known in self.known() {
            over += known.half.over;
            ttl = ttl.min(known.half.ttl);
            for ip in known.half.ips.as_ref() {
                match peers.vacant() {
                    Ok(place) => {
                        use std::net::SocketAddr;
                        place.insert((&SocketAddr::new(*ip, port.get())).into());
                    }
                    Err(_) => over += 1,
                }
            }
        }
        let begin = self.plan.begin.unwrap_or(now);
        let news = crate::News::Found {
            peers: peers.as_ref(),
            hint: Some(wake),
            over,
            ttl: time::Duration::from_secs(ttl.into()),
            took: time::Duration::from_nanos(now.ns().saturating_sub(begin.ns())),
        };
        host.hear(self.key, news);
    }

    fn say(&mut self, news: Option<crate::News<'_, 'd>>) {
        use dope_manifold::{log::Log, worker::Host};
        use std::mem::replace;
        type To<H> = <H as Host>::Log;
        let crate::Target::Name(name, _) = &self.target else {
            return;
        };
        let name = name.as_str();
        let state = match news {
            Some(crate::News::Stale(_)) => State::Stale,
            Some(crate::News::Gone(_)) => State::Gone,
            _ => State::Fine,
        };
        if replace(&mut self.state, state) == state {
            return;
        }
        match news {
            Some(crate::News::Stale(fault)) => To::<H>::warn(format_args!(
                "{name}: {fault}, the addresses known so far stay in use"
            )),
            Some(crate::News::Gone(fault)) => {
                To::<H>::error(format_args!("{name}: {fault}, it has no address now"));
            }
            _ => To::<H>::info(format_args!("{name}: resolved again")),
        }
    }

    fn end(&mut self, host: &mut H, begin: timer::Tick, now: timer::Tick) {
        let life = self.known().map(Known::life).min();
        let mut faults = self.sides.iter().filter_map(|half| half.fault);
        let silence = faults.clone().find(|fault| !fault.is_final());
        let news = if life.is_some() {
            silence.map(crate::News::Stale)
        } else {
            silence.or(faults.next()).map(crate::News::Gone)
        };
        self.say(news);
        if let Some(news) = news {
            host.hear(self.key, news);
        }
        let life = life.filter(|_life| silence.is_none());
        self.plan.rest(life, begin, now);
    }
}

impl<'d, H: crate::Hear<'d, I>, I> chore::Chore<'d> for Seek<'d, H, I> {
    type Host = H;
    type Work = [desk::Wait<'d, crate::Lookup<H::Path>, I>; 2];
    type Out = convert::Infallible;

    fn turn(
        &mut self,
        work: &mut Self::Work,
        host: &mut H,
        now: timer::Tick,
        wake: wake::Wake<'d>,
    ) -> ops::ControlFlow<convert::Infallible, timer::Due> {
        let port = match self.target {
            crate::Target::Name(_, port) => port,
            crate::Target::Peer(peer) => {
                let news = crate::News::Found {
                    peers: &[peer],
                    hint: None,
                    over: 0,
                    ttl: time::Duration::MAX,
                    took: time::Duration::ZERO,
                };
                host.hear(self.key, news);
                return ops::ControlFlow::Continue(timer::Due::NONE);
            }
        };
        let late = self.news.is_past(now);
        self.read(work, host, now);
        let idle = self.is_idle();
        if !self.news.is_none() && (late || idle) {
            self.news = timer::Due::NONE;
            if self.known().next().is_some() {
                self.found(host, port, now, wake);
            }
        }
        if let Some(begin) = self.plan.begin.take_if(|_begin| idle) {
            self.end(host, begin, now);
        } else {
            self.plan.hint();
        }
        if idle && self.plan.is_due(now) {
            self.plan.begin = Some(now);
            for half in &mut self.sides {
                half.server = Some(0);
            }
        }
        for (half, wait) in self.sides.iter().zip(work) {
            if let crate::Target::Name(name, _) = &self.target
                && let Some(server) = half.server
                && let desk::Look::Idle(idle) = wait.look(host.desk())
            {
                use crate::wire::Question;
                let kind = half.kind;
                let desk = host.desk();
                let Some(group) = desk.group(server) else {
                    use dope_sys::kernel::raw::Native;
                    Native::invalid(format_args!("name server {server}"))
                };
                let name = **name;
                let question = Question { name, kind };
                idle.at(group).ask(desk, wake, question);
            }
        }
        let mut due = self.news;
        if self.is_idle() {
            due = due.min(self.plan.next);
        }
        for known in self.known() {
            due = due.min(known.gone);
        }
        ops::ControlFlow::Continue(due)
    }
}
