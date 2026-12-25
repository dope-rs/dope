use dope_sys::{
    ring::{self, soft},
    socket::addr,
};
use std::{cell, collections, ptr};

mod flight;
mod hour;
mod kept;
mod kernel;
mod lab;
mod mail;
mod net;
mod queue;
mod script;
mod sealed;
mod slot;
mod table;
mod trace;
mod what;
mod wire;

pub use kernel::Kernel;
pub use lab::Lab;
pub use mail::Mail;
pub use net::Net;
pub use queue::Queue;
pub use script::Script;
pub use sealed::engine::Engine;
pub use slot::Slot;
pub use what::What;
pub use wire::{
    Wire,
    lent::{Lent, Pen},
};

thread_local! {
    static NEXT: cell::Cell<Option<Net>> = const { cell::Cell::new(None) };
}

/// what an option of a connection bounds
#[derive(Clone, Copy, Debug)]
enum Bound {
    /// received and not read
    Come,
    /// the window that the peer is told of
    Open,
    /// sent and not taken
    Gone,
}

/// a request of a slot, or the result of its receive
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Seen {
    Asks(What),
    /// a page of the group was filled
    Had,
    /// no page was free for the bytes
    Dry,
}

/// a snapshot of a pending operation from `Net::peek`
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Held {
    /// a shutdown of both directions or a reset has marked this operation
    pub told: bool,
    /// the entry requests multiple completions
    pub stays: bool,
    /// bytes that a receive may still take, zero if there is no bound
    pub left: u32,
    pub bytes: Vec<u8>,
    pub peer: Option<std::net::SocketAddr>,
}

/// who consumes the entries of a played ring
pub trait Taker {
    const AWAY: bool;
}

/// the kernel, on every enter
pub enum Enter {}

/// a polling thread; [`Net::take`] limits how far it gets
pub enum Beside {}

impl Taker for Enter {
    const AWAY: bool = false;
}

impl Taker for Beside {
    const AWAY: bool = true;
}

#[derive(Default)]
struct Log {
    entries: Vec<What>,
    /// recorded once `Net::seen` was called
    seen: Option<Vec<(u32, Seen)>>,
    trace: Option<trace::Trace>,
}

impl Log {
    fn see(&mut self, slot: u32, seen: Seen) {
        if let Some(all) = &mut self.seen {
            all.push((slot, seen));
        }
    }
}

#[derive(Default)]
struct State {
    log: Log,
    flying: Vec<flight::Flight>,
    ready: collections::VecDeque<ring::raw::Return>,
    spilt: bool,
    lives: Vec<Life>,
    tables: collections::BTreeMap<u16, table::Table>,
    peers: collections::BTreeMap<u32, Peer>,
    order: Order,
}

#[derive(Default)]
struct Order {
    most: Option<u32>,
    turn: usize,
    late: bool,
    blind: bool,
    /// tells that nothing is left of a send, whatever is
    lies: bool,
    /// entries reported as taken but held back
    owed: u32,
    hour: hour::Hour,
}

#[derive(Clone, Copy, Debug)]
enum Life {
    Open,
    /// both sides have ended
    Over,
    /// the same, and its peer has not taken all
    Left,
    Closed,
}

#[derive(Default)]
struct Peer {
    space: Option<usize>,
    /// bytes of the one send that the kernel holds for it; `None`: it never says so
    queue: Option<usize>,
    got: Vec<u8>,
    said: Vec<u8>,
    /// the peer has ended its side
    is_over: bool,
}

/// one datagram send inspected by `Net::batch`
pub struct Batch {
    pub to: addr::Internet,
    /// number of input buffers before segmentation
    pub parts: usize,
    /// each packet's original memory address and a copy of its bytes
    pub packets: Vec<(usize, Vec<u8>)>,
}

const READ: [What; 2] = [What::Recv, What::Pick];
const ENDS: [What; 2] = [What::Shut, What::End];
const SPOILT: u8 = 0xee;

impl State {
    fn find(&self, slot: u32, kinds: &[What]) -> Option<&flight::Flight> {
        self.flying.iter().find(|f| f.fits(slot, kinds))
    }

    /// the matching request, or slot and kinds if there is none
    fn at(&self, slot: u32, kinds: &[What]) -> Result<usize, (u32, Vec<What>)> {
        let at = self.flying.iter().position(|f| f.fits(slot, kinds));
        at.ok_or_else(|| (slot, kinds.to_vec()))
    }

    fn remove(&mut self, slot: u32, kinds: &[What]) -> flight::Flight {
        self.flying
            .remove(self.at(slot, kinds).expect("a flight like it"))
    }

    /// completes a request, returns it if more completions follow
    fn land(&mut self, flight: flight::Flight, value: i32, flags: u32) -> Option<flight::Flight> {
        if value >= 0 && matches!(flight.what, What::Accept | What::Connect) {
            self.lives[flight.slot as usize] = Life::Open;
        }
        if flight.what == What::Untaken
            && let life @ (Life::Over | Life::Left) = &mut self.lives[flight.slot as usize]
        {
            *life = if value > 0 { Life::Left } else { Life::Over };
        }
        let (row, rest) = flight.answer(value, flags);
        self.ready.extend(row);
        rest
    }

    fn is_busy(&self, slot: u32, kinds: &[What]) -> bool {
        self.flying.iter().any(|f| !f.told && f.fits(slot, kinds))
    }

    fn submit(&mut self, taken: soft::Taken) {
        let mut flight = flight::Flight::new(taken).expect("a known operation");
        let (what, slot) = (flight.what, flight.slot);
        self.log.entries.push(what);
        self.log.see(slot, Seen::Asks(what));
        if let Some(trace) = &mut self.log.trace {
            trace.ask(&mut flight);
        }
        let target = if what == What::Accept {
            flight.entry().file.cast_unsigned()
        } else {
            slot
        };
        if !matches!(what, What::Write | What::Read) {
            let life = self.lives[target as usize];
            let fits = match life {
                Life::Open => true,
                Life::Over => matches!(what, What::End | What::Close | What::Untaken),
                Life::Left => matches!(what, What::Reset | What::Close | What::Untaken),
                Life::Closed => what == What::Connect,
            };
            assert!(fits, "{what:?} on slot {target}, which is {life:?}");
        }
        match what {
            What::Close => {
                let on = |f: &flight::Flight| {
                    f.slot == slot || !f.told && f.entry().file.cast_unsigned() == slot
                };
                assert!(
                    !self.flying.iter().any(on),
                    "close while flying on slot {slot}"
                );
                self.lives[slot as usize] = Life::Closed;
                if let Some(peer) = self.peers.get_mut(&slot) {
                    // unread bytes are dropped with the connection
                    peer.said.clear();
                    peer.queue = peer.queue.and(Some(0));
                    peer.is_over = false;
                }
            }
            What::Set => {}
            What::Untaken if let Some(held) = held(self, slot) => {
                let told = if self.order.lies { 0 } else { held };
                self.land(flight, told as i32, 0);
            }
            // a peer that takes all at once has left nothing
            What::Untaken if !self.order.late => drop(self.land(flight, 0, 0)),
            What::Reset => self.tell(&flight),
            What::End => {
                self.tell(&flight);
                if self.order.late {
                    self.flying.push(flight);
                } else {
                    self.land(flight, 0, 0);
                }
            }
            What::Shut if !self.order.late => drop(self.land(flight, 0, 0)),
            What::Now => {
                assert!(
                    !self.is_busy(slot, &[What::Send]),
                    "two sends on slot {slot}"
                );
                let count = self.now(slot, &flight.read(usize::MAX).expect("bytes"));
                self.land(flight, count, 0);
            }
            _ => {
                if READ.contains(&what) {
                    assert!(!self.is_busy(slot, &READ), "two receives on slot {slot}");
                    if let Some(room) = flight.room() {
                        room.fill(SPOILT);
                    }
                } else if what == What::Send || what == What::Listen {
                    assert!(!self.is_busy(slot, &[what]), "two {what:?} on slot {slot}");
                }
                self.flying.push(flight);
                self.hear(slot);
                fill(self, slot);
            }
        }
    }

    fn hear(&mut self, slot: u32) {
        while let Some(at) = self.flying.iter().position(|f| f.fits(slot, &READ)) {
            let room = self.room(at).max(1);
            let peer = self.peers.get(&slot);
            let Some(peer) = peer.filter(|peer| peer.is_over || !peer.said.is_empty()) else {
                return;
            };
            let bytes = peer.said[..room.min(peer.said.len())].to_vec();
            let Some(count) = self.bytes(at, &bytes) else {
                return;
            };
            if let Some(peer) = self.peers.get_mut(&slot) {
                peer.said.drain(..count);
            }
        }
    }

    fn room(&mut self, at: usize) -> usize {
        let f = &mut self.flying[at];
        let entry = f.entry();
        if let Some(room) = f.room() {
            return room.len();
        }
        let table = self.tables.get_mut(&entry.group).expect("table");
        table
            .rows
            .pick(entry.length)
            .map_or(0, |page| page.room.len())
    }

    fn bytes(&mut self, at: usize, bytes: &[u8]) -> Option<usize> {
        let mut f = self.flying.remove(at);
        let flags = match bytes {
            [_, ..] => match f.room() {
                Some(room) => {
                    put(room, bytes);
                    0
                }
                None => {
                    let entry = f.entry();
                    let table = self.tables.get_mut(&entry.group).expect("table");
                    let page = table.rows.pick(entry.length);
                    let seen = if page.is_some() { Seen::Had } else { Seen::Dry };
                    self.log.see(f.slot, seen);
                    let Some(page) = page else {
                        use libc::ENOBUFS;
                        self.land(f, -ENOBUFS, 0);
                        return None;
                    };
                    table.taken = table.taken.wrapping_add(1);
                    put(page.room, bytes);
                    f.taken.advance(page.land(), bytes.len() as u32)
                }
            },
            [] => 0,
        };
        if let Some(rest) = self.land(f, bytes.len() as i32, flags) {
            self.flying.insert(at, rest);
        }
        Some(bytes.len())
    }

    fn now(&mut self, slot: u32, bytes: &[u8]) -> i32 {
        let peer = self.peers.entry(slot).or_default();
        let room = match &mut peer.queue {
            Some(held @ 0) => {
                *held = bytes.len();
                usize::MAX
            }
            Some(_) => 0,
            None => peer.space.unwrap_or(usize::MAX),
        };
        let count = room.min(bytes.len());
        if count == 0 && !bytes.is_empty() {
            use libc::EAGAIN;
            return -EAGAIN;
        }
        peer.space = peer.space.map(|space| space - count);
        peer.got.extend(&bytes[..count]);
        count as i32
    }

    fn tell(&mut self, by: &flight::Flight) {
        self.lives[by.slot as usize] = Life::Over;
        for f in &mut self.flying {
            f.told |= f.entry().file == by.entry().file && !ENDS.contains(&f.what);
        }
        if self.order.late {
            return;
        }
        for f in self.flying.extract_if(.., |f| f.told) {
            let value = f.after(by.what);
            self.ready.extend(f.answer(value, 0).0);
        }
    }

    fn resize(&mut self, files: usize) {
        self.lives.resize(files, Life::Open);
    }

    fn open(&mut self, slot: u32) {
        self.lives[slot as usize] = Life::Open;
    }

    fn table(
        &mut self,
        group: u16,
        count: ring::Depth,
    ) -> Result<ptr::NonNull<ring::raw::Buf>, dope_sys::kernel::Error> {
        let table = table::Table::new(count)?;
        let base = table.rows.base();
        let prior = self.tables.insert(group, table);
        assert!(prior.is_none(), "duplicate buffer group {group}");
        Ok(base)
    }

    fn pass<T: Taker>(
        &mut self,
        count: u32,
        until: ring::raw::Until,
        rows: &mut soft::Rows,
    ) -> u32 {
        let taken = matches!(until, ring::raw::Until::Taken);
        let all = count + self.order.owed;
        let now = match self.order.most {
            Some(most) if !(T::AWAY && taken) => all.min(most),
            _ => all,
        };
        let told = if self.order.blind {
            self.order.owed = all - now;
            count
        } else {
            now
        };
        let mut later = if taken && !self.spilt {
            use std::mem::take;
            take(&mut self.ready)
        } else {
            collections::VecDeque::new()
        };
        for _ in 0..now {
            self.submit(rows.next().expect("published entry"));
        }
        let mut from = 0;
        while let Some((&slot, _)) = self.peers.range(from..).next() {
            fill(self, slot);
            from = slot + 1;
        }
        let back = self.tables.values_mut().map(table::Table::back);
        let back = back.map(u32::from).sum();
        if let Some(trace) = &mut self.log.trace {
            trace.enter(back, until);
        }
        if !self.ready.is_empty() {
            let count = self.ready.len();
            self.ready.rotate_left(self.order.turn / 2 % count);
            if self.order.turn % 2 == 1 {
                self.ready.make_contiguous().reverse();
            }
        }
        let mut is_quiet = now == all;
        while !(taken && self.spilt)
            && let Some(&row) = self.ready.front()
            && rows.answer(row).is_ok()
        {
            self.ready.pop_front();
            is_quiet = false;
        }
        self.spilt = !self.ready.is_empty();
        later.append(&mut self.ready);
        self.ready = later;
        if is_quiet && self.ready.is_empty() {
            self.order.hour.wait(until);
        } else {
            self.order.hour.step();
        }
        told
    }

    fn end(&mut self) {
        for mut f in self.flying.drain(..) {
            if let Some(room) = f.room() {
                room.fill(SPOILT);
            }
        }
        while let Some((_, table)) = self.tables.pop_first() {
            use crate::play::kept::KEPT;
            KEPT.with_borrow_mut(|kept| kept.tables.push(table.rows));
        }
    }
}

fn put(room: &mut [u8], bytes: &[u8]) {
    let (size, count) = (room.len(), bytes.len());
    assert!(count <= size, "receive room {size} for {count} bytes");
    room[..count].copy_from_slice(bytes);
}

/// bytes of a send that a peer has not taken, if the kernel says so
fn held(state: &State, slot: u32) -> Option<usize> {
    state.peers.get(&slot)?.queue
}

/// a send that waits goes into the queue as soon as that is empty, whole
fn fill(state: &mut State, slot: u32) {
    if held(state, slot) == Some(0)
        && let Ok(at) = state.at(slot, &[What::Send])
    {
        let mut flight = state.flying.remove(at);
        let bytes = flight.read(usize::MAX).expect("bytes");
        let count = state.now(slot, &bytes);
        state.land(flight, count, 0);
    }
}
