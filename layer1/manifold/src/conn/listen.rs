use crate::{
    conn::{self, life, scale},
    io,
    log::Log as _,
    worker,
};
use dope::{queue, timer, wake};
use dope_sys::{kernel, ring};
use o3::proof::outcome;
use std::{collections, num};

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
    /// rows already told to go for those in `line`
    asked: usize,
    /// logged that all rows are taken, and none has been free since
    warned: bool,
    /// nothing to do until a completion
    calm: bool,
    due: timer::Due,
    /// closes connections when memory runs short
    pub(crate) scale: scale::Scale,
    pub(crate) limit: L,
}

impl<'d, L: conn::Limit, const DOORS: usize> Listen<'d, L, DOORS> {
    /// `places`: sockets, each with its most accepts under way; `share`: workers in the same memory
    pub fn new(
        places: impl IntoIterator<Item = (queue::Slot<'d>, u32)>,
        limit: L,
        share: num::NonZeroU32,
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
                pause: timer::Due::NONE,
                is_short: false,
            });
        }
        Self {
            ports,
            line: collections::VecDeque::with_capacity(DOORS),
            asked: 0,
            warned: false,
            calm: false,
            due: timer::Due::NONE,
            scale: scale::Scale::new(share),
            limit,
        }
    }

    fn heard<F: queue::Field>(&mut self, event: worker::Other<'_, 'd>) -> Result<(), outcome::Dry> {
        match event.once::<F, queue::Poll>() {
            Ok((receipt, _)) => {
                let (door, result, _) = receipt.read();
                let port = &mut self.ports[door as usize];
                port.poll = match port.poll {
                    Poll::Shut => Poll::Shut,
                    Poll::Out if result.is_ok() => {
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
        rows.min(doors * Self::cap(rows).min(256))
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
                use crate::{
                    conn::{scale::RX, seat::Seats},
                    io::Origin,
                };
                let count = conns.seats.growth();
                *count += RX;
                conns
                    .door
                    .scale
                    .check::<Self::Log, _>(count, &mut conns.door.limit, now);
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
                if let Some(pass) = conns.door.limit.come(&from) {
                    conns.open(row, (from, pass), now, host, bell, slots);
                    return Ok(());
                }
                slots.close(conns.stock.files.at(row));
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
        use crate::conn::seat::Seats;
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
        let mut next = timer::Due::NONE;
        if conns.door.scale.is_due(*conns.seats.growth()) {
            if conns.ready(ring).is_err() {
                return;
            }
            use std::ops::ControlFlow;
            match scale::Scale::pause(conns, now, host, ring, bell) {
                ControlFlow::Continue(due) => next = due,
                ControlFlow::Break(due) => {
                    conns.door.due = due;
                    conns.door.calm = false;
                    return;
                }
            }
            conns.door.due = next;
        }
        if conns.door.calm {
            return;
        }
        conns.door.due = next;
        while let Some(&door) = conns.door.line.front() {
            let Ok(slots) = ring.room() else { return };
            let Some(row) = conns.reserve(host) else {
                if !conns.door.warned {
                    conns.door.warned = true;
                    let rows = conns.stock.most;
                    Self::Log::warn(format_args!(
                        "all {rows} connections are taken, a new one waits until one is free"
                    ));
                }
                break;
            };
            conns.door.line.pop_front();
            if conns.door.asked > 0 {
                conns.door.asked -= 1;
            }
            Self::arm(conns, door, row, slots);
        }
        while conns.door.asked < conns.door.line.len() && conns.ready(ring).is_ok() {
            use crate::conn::life::Event;
            let Ok(slots) = ring.room() else { return };
            let (row, event) = match scale::Scale::slow(conns, now) {
                Some(row) => (row, Event::Spare),
                None => match conns.quiet.oldest(&conns.rows, conns.round.pass, now) {
                    Ok(row) => (row, Event::Tell),
                    Err(delay) => {
                        conns.door.due = conns.door.due.min(now.until(delay));
                        break;
                    }
                },
            };
            conns.door.asked += 1;
            conns.step(row, event, now, host, bell, slots);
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
            if space && let Some(row) = conns.reserve(host) {
                Self::arm(conns, at as u8, row, slots);
            } else {
                space = false;
                all = false;
                let port = &mut conns.door.ports[at];
                if matches!(port.poll, Poll::Off) {
                    let _ = slots.ask::<queue::Poll, crate::conn::Gate<N>>(port.slot, at as u32);
                    port.poll = Poll::Out;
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
                    let Some(row) = conns.reserve(host) else {
                        return;
                    };
                    Self::arm(conns, at as u8, row, slots);
                }
            }
            conns.door.warned &= conns.is_full();
            conns.door.calm = !conns.door.warned;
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
