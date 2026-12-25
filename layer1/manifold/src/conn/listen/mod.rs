use crate::{
    conn::{self, life},
    io,
    log::Log as _,
    worker,
};
use dope::{queue, timer, wake};
use dope_sys::{kernel, ring};
use o3::proof::outcome;
use std::collections;

mod need;

/// most accepts of a door under way
const CAP: u32 = 256;

/// the poll of a listening socket while no row is free
enum Poll {
    Off,
    Out,
    /// under way, but an accept has replaced it
    Stale,
    There,
    Shut,
}

struct Port<'d> {
    /// the listening socket
    slot: queue::Slot<'d>,
    /// most accepts under way
    depth: u32,
    /// accepts under way
    flying: u32,
    poll: Poll,
    /// the poll is as young as this pass
    is_new: bool,
    /// rows for those who wait, when the poll has found one
    wave: u32,
    /// no accepts until then, after an accept failed for lack of resources
    pause: timer::Due,
    /// that failure is logged
    is_short: bool,
}

/// accepts connections from up to `DOORS` listening sockets
pub struct Listen<'d, L, const DOORS: usize> {
    /// by door
    ports: Vec<Port<'d>>,
    /// doors with a client waiting for a row
    line: collections::VecDeque<u8>,
    /// nothing to do until a completion
    calm: bool,
    due: timer::Due,
    told: need::Told,
    purse: &'d conn::Purse,
    /// what a row takes that comes in by each door
    rests: Vec<u32>,
    limit: L,
}

impl<'d, L: conn::Limit, const DOORS: usize> Listen<'d, L, DOORS> {
    /// `places`: sockets opened with `option::Set::serve`, and most accepts under way; `purse`: what guests may fill
    pub fn new(
        places: impl IntoIterator<Item = (queue::Slot<'d>, u32)>,
        limit: L,
        purse: &'d conn::Purse,
    ) -> Self {
        const { assert!(DOORS > 0 && DOORS <= 256) }
        let mut ports = Vec::with_capacity(DOORS);
        for (slot, depth) in places {
            if ports.len() == DOORS || depth == 0 {
                kernel::raw::Native::invalid(format_args!("listener {} depth {depth}", ports.len()))
            }
            ports.push(Port {
                slot,
                depth,
                flying: 0,
                poll: Poll::Off,
                is_new: false,
                wave: 0,
                pause: timer::Due::NONE,
                is_short: false,
            });
        }
        let rests = vec![purse.row(); ports.len()];
        Self {
            ports,
            line: collections::VecDeque::with_capacity(DOORS),
            calm: false,
            due: timer::Due::NONE,
            told: need::Told::default(),
            purse,
            rests,
            limit,
        }
    }

    /// what `limit::House::row` says for each door; without it every row pays for the dearest
    #[must_use]
    pub fn rests(mut self, rests: impl IntoIterator<Item = u32>) -> Self {
        for (own, rest) in self.rests.iter_mut().zip(rests) {
            *own = rest;
        }
        self
    }

    fn heard<F: queue::Field>(&mut self, event: worker::Other<'_, 'd>) -> Result<(), outcome::Dry> {
        match event.once::<F, queue::Poll>() {
            Ok((receipt, _)) => {
                let (door, result, _) = receipt.read();
                let port = &mut self.ports[door as usize];
                port.poll = match port.poll {
                    Poll::Shut => Poll::Shut,
                    Poll::Out if result.is_ok() => {
                        // there was somebody at once: more of them stand in the line
                        let more = if port.is_new { 2 * port.wave } else { 0 };
                        port.wave = more.clamp(1, port.depth.min(CAP));
                        self.line.push_back(door as u8);
                        Poll::There
                    }
                    _ => Poll::Off,
                };
            }
            Err(event) => {
                use dope::queue::Shut;
                let Ok((receipt, slots)) = event.once::<F, Shut>() else {
                    return Err(outcome::Dry);
                };
                slots.close(self.ports[receipt.read().0 as usize].slot);
            }
        }
        self.calm = false;
        Ok(())
    }

    const fn cap(rows: u32) -> u32 {
        1 + rows.saturating_sub(DOORS as u32) / (16 * DOORS as u32)
    }

    fn arm<K: conn::Kind<'d, Door = Self>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        door: u8,
        row: u32,
        slots: queue::Slots<'_, 'd, queue::One>,
    ) {
        let port = &mut conns.door.ports[door as usize];
        let Some(loan) = conns.gates.blank.pop() else {
            kernel::raw::Native::invalid(format_args!("no peer for listener {door}"))
        };
        conns.gates.sent[conns.gates.lane.index(&loan) as usize] = (row, door);
        let _ = loan.submit::<queue::Accept, _>(slots, (port.slot, conns.stock.files.at(row)));
        port.flying += 1;
        port.poll = match port.poll {
            Poll::Out | Poll::Stale => Poll::Stale,
            _ => Poll::Off,
        };
    }
}

impl<'d, P: io::Protocol<'d>, L: conn::Limit, const DOORS: usize> life::Door<'d, P>
    for Listen<'d, L, DOORS>
where
    P::Hold: Default,
    P::Host: worker::Host,
{
    type Log = <P::Host as worker::Host>::Log;
    type Pass = L::Permit;
    const NEED: u32 = 2 * DOORS as u32;
    const MORE: u32 = DOORS as u32;

    fn depth(rows: u32) -> u32 {
        let doors = DOORS as u32;
        rows.min(doors * Self::cap(rows).min(CAP))
    }

    fn ranks(&self, rows: u32) -> conn::Ranks<'d> {
        self.purse.ranks(rows)
    }

    fn most(&self, rows: u32) -> u32 {
        rows.min(self.purse.seats()).max(DOORS as u32)
    }

    fn house(&self, rows: u32, windows: usize) -> Option<Box<life::House>> {
        self.purse.house(rows, windows)
    }

    fn make(&mut self, _: &mut P::Host) -> P::Hold {
        P::Hold::default()
    }

    fn end(
        &mut self,
        _: L::Permit,
        hold: &mut P::Hold,
        _: &mut P::Host,
        _: &io::Cause<P::Error>,
        _: timer::Tick,
    ) {
        *hold = P::Hold::default();
    }

    fn land<K: conn::Kind<'d, Protocol = P, Door = Self>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        event: worker::Other<'_, 'd>,
        now: timer::Tick,
        host: &mut P::Host,
        bell: &'d wake::Bell,
    ) -> Result<(), outcome::Dry> {
        let (receipt, slots) = match event.once::<crate::conn::Gate<N>, queue::Accept>() {
            Ok(opened) => opened,
            Err(event) => return conns.door.heard::<crate::conn::Gate<N>>(event),
        };
        conns.door.calm = false;
        let (peer, result, _) = conns.gates.lane.settle(receipt);
        let (row, door) = conns.gates.sent[conns.gates.lane.index(&peer) as usize];
        let port = &mut conns.door.ports[door as usize];
        port.flying -= 1;
        match result {
            Ok(()) => {
                use crate::io::Origin;
                if port.is_short {
                    port.is_short = false;
                    Self::Log::info(format_args!("accepts connections again"));
                }
                let from = Origin {
                    door,
                    peer: peer.address().ok(),
                    alpn: None,
                    leaf: None,
                };
                conns.gates.blank.push(peer);
                let slot = conns.stock.files.at(row);
                if let Some(pass) = conns.door.limit.come(&from) {
                    use dope::queue::{Bound, Set};
                    let set = if from.peer.is_some() {
                        // from here on the kernel no longer grows its buffer by itself
                        Set::Come(Bound::FIRST)
                    } else {
                        // a Unix socket takes nothing from its listener, and is charged for what it sends
                        Set::Gone(Bound::FIRST)
                    };
                    let slots = slots.set(slot, set);
                    conns.open(row, (from, pass), now, host, bell, slots);
                    return Ok(());
                }
                let slots = match conns.ranks.choice().tail(now) {
                    Ok(()) => slots.skip(),
                    Err(outcome::Dry) => slots.reset(slot),
                };
                slots.close(slot);
            }
            Err(error) => {
                conns.gates.blank.push(peer);
                use dope_sys::socket::accept::Failure;
                if let Failure::Resource(cause) = error {
                    use crate::keep::after;
                    use dope::timer::Span;
                    port.pause = after(now, Span::ms(100));
                    if !port.is_short {
                        use dope_sys::kernel::Error;
                        port.is_short = true;
                        let cause = Error::from(cause);
                        Self::Log::warn(format_args!("cannot accept connections: {cause}"));
                    }
                }
            }
        }
        conns.release(row);
        Ok(())
    }

    fn admit<K: conn::Kind<'d, Protocol = P, Door = Self>, N: worker::Nat, R: ring::raw::Kernel>(
        conns: &mut conn::Conns<'d, K, N>,
        now: timer::Tick,
        host: &mut P::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) {
        use crate::conn::listen::need::Need;
        if conns.round.leaves {
            conns.door.due = timer::Due::NONE;
            for (port, at) in conns.door.ports.iter_mut().zip(0..) {
                if !matches!(port.poll, Poll::Shut)
                    && let Ok(slots) = ring.room::<queue::One>()
                {
                    let _ = slots.end::<crate::conn::Gate<N>>(port.slot, at);
                    port.poll = Poll::Shut;
                }
            }
            return;
        }
        let mut need = Need {
            conns,
            now,
            host,
            bell,
        };
        if need.conns.ranks.is_short() {
            need.short();
        }
        if need.conns.door.calm {
            return;
        }
        need.conns.door.due = timer::Due::NONE;
        for port in &mut need.conns.door.ports {
            port.is_new = false;
        }
        if !need.conns.door.told.ends.is_empty() {
            need.ends(ring);
        }
        if !need.conns.door.line.is_empty() && need.turn(ring).is_err() {
            return;
        }
        let Need { conns, host, .. } = need;
        while let Some(&door) = conns.door.line.front() {
            let Ok(slots) = ring.room() else { return };
            let price = conns.door.rests[usize::from(door)];
            let Some(row) = conns.reserve(host, price) else {
                break;
            };
            conns.door.line.pop_front();
            Self::arm(conns, door, row, slots);
        }
        let mut space = conns.door.line.is_empty();
        let mut all = true;
        for at in 0..conns.door.ports.len() {
            let port = &mut conns.door.ports[at];
            if port.pause.is_past(now) {
                port.pause = timer::Due::NONE;
            } else if !port.pause.is_none() {
                all = false;
                conns.door.due = conns.door.due.min(port.pause);
                continue;
            }
            if port.flying != 0 {
                continue;
            }
            let Ok(slots) = ring.room::<queue::One>() else {
                return;
            };
            let price = conns.door.rests[at];
            if space && let Some(row) = conns.reserve(host, price) {
                Self::arm(conns, at as u8, row, slots);
            } else {
                space = false;
                all = false;
                let port = &mut conns.door.ports[at];
                if matches!(port.poll, Poll::Off) {
                    let _ = slots.ask::<queue::Poll, crate::conn::Gate<N>>(port.slot, at as u32);
                    (port.poll, port.is_new) = (Poll::Out, true);
                }
            }
        }
        if all {
            let cap = Self::cap(conns.stock.most);
            for at in 0..conns.door.ports.len() {
                let port = &conns.door.ports[at];
                for _ in port.flying..cap.min(port.depth) {
                    if conns.gates.blank.is_empty() {
                        return;
                    }
                    let Ok(slots) = ring.room() else { return };
                    let Some(row) = conns.reserve(host, conns.door.rests[at]) else {
                        return;
                    };
                    Self::arm(conns, at as u8, row, slots);
                }
            }
            if conns.door.told.ends.is_empty() {
                // nobody waits for a guest to go: a clock that is left would wake the worker for ever
                (conns.door.calm, conns.door.due) = (true, timer::Due::NONE);
            }
        }
    }

    fn rest<K: conn::Kind<'d, Protocol = P, Door = Self>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        _: timer::Tick,
        _: &mut P::Host,
    ) -> timer::Due {
        conns.door.due
    }
}
