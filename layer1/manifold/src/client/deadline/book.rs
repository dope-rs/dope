use std::{mem, ptr::NonNull};

use crate::network::{
    connection::{pool, slot::types},
    wire,
};
use dope_core::driver::{
    route::{Identity, KeyTag, table},
    schedule::clock,
};
use o3::{
    alloc::raw::Block,
    base::time::Positive,
    depot::{capacity, heap},
};

use crate::client::deadline;

type Heap<'d, ID> = Block<
    heap::raw::Capacity<(pool::Key<'d, ID>, Entry<'d>), u32, Lane<'d>, capacity::Count, true>,
    u32,
    NonNull<Lane<'d>>,
>;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Entry<'d> {
    at: clock::Deadline<'d>,
    kind: deadline::Kind,
}

#[derive(Clone, Copy)]
struct Lane<'d> {
    fixed: [Option<clock::Deadline<'d>>; deadline::Fixed::COUNT],
    reception: Option<Reception<'d>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Reception<'d> {
    at: clock::Deadline<'d>,
    since: clock::Moment<'d>,
}

impl<'d> Lane<'d> {
    const EMPTY: Self = Self {
        fixed: [None; deadline::Fixed::COUNT],
        reception: None,
    };

    fn next(&self) -> Option<Entry<'d>> {
        let mut next = self.reception.map(|recv| Entry {
            at: recv.at,
            kind: deadline::Kind::Inbound,
        });
        for kind in deadline::Fixed::ALL {
            let Some(at) = self.fixed[kind.index()] else {
                continue;
            };
            let entry = Entry {
                at,
                kind: kind.kind(),
            };
            if next.is_none_or(|next| entry < next) {
                next = Some(entry);
            }
        }
        next
    }

    fn set(&mut self, kind: deadline::Fixed, at: clock::Deadline<'d>) -> Entry<'d> {
        let armed = Entry {
            at,
            kind: kind.kind(),
        };
        self.fixed[kind.index()] = Some(at);
        self.next().unwrap_or(armed)
    }

    fn cancel(&mut self, kind: deadline::Kind) {
        match kind {
            deadline::Kind::Connect => self.fixed[deadline::Fixed::Connect.index()] = None,
            deadline::Kind::Inbound => self.reception = None,
            deadline::Kind::Send => self.fixed[deadline::Fixed::Send.index()] = None,
            deadline::Kind::Lifetime => self.fixed[deadline::Fixed::Lifetime.index()] = None,
        }
    }

    fn is_armed(&self, kind: deadline::Fixed) -> bool {
        self.fixed[kind.index()].is_some()
    }

    fn recv_since(
        &self,
        now: clock::Moment<'d>,
        seen: Option<clock::Moment<'d>>,
    ) -> clock::Moment<'d> {
        match self.reception {
            Some(recv) => match seen {
                Some(seen) if seen > recv.since => seen,
                Some(_) | None => recv.since,
            },
            None => now,
        }
    }

    fn arm_recv(&mut self, since: clock::Moment<'d>, at: clock::Deadline<'d>) {
        self.reception = Some(Reception { at, since });
    }
}

pub(in crate::client) struct Book<'d, ID: Identity> {
    entries: Heap<'d, ID>,
}

/// A popped deadline borrowing its book until the caller resolves the expiry.
#[must_use = "an expired deadline must be resolved"]
pub(in crate::client) struct Expired<'a, 'd, ID: Identity> {
    book: &'a mut Book<'d, ID>,
    key: pool::Key<'d, ID>,
    priority: Entry<'d>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::client) enum Rearm {
    Future,
    Expired,
}

impl<'d, ID: Identity> Book<'d, ID> {
    fn new_fixed(
        &mut self,
        key: pool::Key<'d, ID>,
        kind: deadline::Fixed,
        at: clock::Deadline<'d>,
    ) -> Entry<'d> {
        let mut lane = Lane::EMPTY;
        lane.fixed[kind.index()] = Some(at);
        *unsafe { self.entries.resident_mut(key) } = lane;
        Entry {
            at,
            kind: kind.kind(),
        }
    }

    fn arm(&mut self, key: pool::Key<'d, ID>, kind: deadline::Fixed, at: clock::Deadline<'d>) {
        match unsafe { self.entries.position(key) } {
            u32::MAX => {
                let next = self.new_fixed(key, kind, at);
                // SAFETY: this absent index leaves one spare slot in the identical domain.
                unsafe {
                    heap::raw::Source::append(&mut self.entries, (key, next));
                }
            }
            position if unsafe { self.entries.heap_value(position as usize) }.0 == key => {
                let next = unsafe { self.entries.resident_mut(key) }.set(kind, at);
                // SAFETY: this exact generation retains its reverse-map entry and resident.
                unsafe {
                    heap::raw::Source::replace::<true>(
                        &mut self.entries,
                        position as usize,
                        (key, next),
                    );
                }
            }
            position => {
                let next = self.new_fixed(key, kind, at);
                // SAFETY: the replacement owns the same index; its new generation resets the lane.
                unsafe {
                    heap::raw::Source::replace::<false>(
                        &mut self.entries,
                        position as usize,
                        (key, next),
                    );
                }
            }
        }
    }

    pub(in crate::client) fn arm_after<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &types::Control<'w, 'd, ID, W>,
        kind: deadline::Fixed,
        now: clock::Moment<'d>,
        window: Positive,
    ) where
        'd: 'w,
        ID: 'w,
    {
        self.arm(source.key(), kind, now.clamp_add(window));
    }

    pub(in crate::client) fn ensure_after<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &types::Control<'w, 'd, ID, W>,
        kind: deadline::Fixed,
        now: clock::Moment<'d>,
        window: Positive,
    ) where
        'd: 'w,
        ID: 'w,
    {
        let key = source.key();
        match unsafe { self.entries.position(key) } {
            u32::MAX => {
                let next = self.new_fixed(key, kind, now.clamp_add(window));
                // SAFETY: the absent source index supplies one spare position.
                unsafe {
                    heap::raw::Source::append(&mut self.entries, (key, next));
                }
            }
            position if unsafe { self.entries.heap_value(position as usize) }.0 == key => {
                let lane = unsafe { self.entries.resident_mut(key) };
                if lane.is_armed(kind) {
                    return;
                }
                let next = lane.set(kind, now.clamp_add(window));
                // SAFETY: this exact generation remains in the admitted position.
                unsafe {
                    heap::raw::Source::replace::<true>(
                        &mut self.entries,
                        position as usize,
                        (key, next),
                    );
                }
            }
            position => {
                let next = self.new_fixed(key, kind, now.clamp_add(window));
                // SAFETY: this is a replacement generation of the same physical index.
                unsafe {
                    heap::raw::Source::replace::<false>(
                        &mut self.entries,
                        position as usize,
                        (key, next),
                    );
                }
            }
        }
    }

    pub(in crate::client) fn cancel<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &types::Control<'w, 'd, ID, W>,
        kind: deadline::Kind,
    ) where
        'd: 'w,
        ID: 'w,
    {
        let key = source.key();
        let position = unsafe { self.entries.position(key) };
        if position == u32::MAX {
            return;
        }
        // SAFETY: this non-vacant reverse position names one initialized entry.
        let current = unsafe { self.entries.heap_value(position as usize) };
        if current.0 != key {
            return;
        }
        let first = current.1.kind;
        let lane = unsafe { self.entries.resident_mut(key) };
        lane.cancel(kind);
        if first != kind {
            return;
        }
        match lane.next() {
            Some(next) => {
                // SAFETY: cancellation changed only this live generation's priority.
                unsafe {
                    heap::raw::Source::replace::<true>(
                        &mut self.entries,
                        position as usize,
                        (key, next),
                    );
                }
            }
            None => {
                // SAFETY: this exact live member has no remaining deadlines.
                unsafe {
                    heap::raw::Source::remove(&mut self.entries, position as usize);
                }
            }
        }
    }

    fn new_recv(
        &mut self,
        key: pool::Key<'d, ID>,
        now: clock::Moment<'d>,
        window: Positive,
    ) -> Entry<'d> {
        let at = now.clamp_add(window);
        let mut lane = Lane::EMPTY;
        lane.arm_recv(now, at);
        *unsafe { self.entries.resident_mut(key) } = lane;
        Entry {
            at,
            kind: deadline::Kind::Inbound,
        }
    }

    pub(in crate::client) fn arm_inbound<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &types::Control<'w, 'd, ID, W>,
        now: clock::Moment<'d>,
        seen: Option<clock::Moment<'d>>,
        window: Positive,
    ) where
        'd: 'w,
        ID: 'w,
    {
        let key = source.key();
        match unsafe { self.entries.position(key) } {
            u32::MAX => {
                let next = self.new_recv(key, now, window);
                // SAFETY: this absent admitted index supplies one spare heap position.
                unsafe {
                    heap::raw::Source::append(&mut self.entries, (key, next));
                }
            }
            position if unsafe { self.entries.heap_value(position as usize) }.0 == key => {
                let lane = unsafe { self.entries.resident_mut(key) };
                let since = lane.recv_since(now, seen);
                let at = since.clamp_add(window);
                if lane.reception == Some(Reception { at, since }) {
                    return;
                }
                lane.arm_recv(since, at);
                let next = lane.next().unwrap_or(Entry {
                    at,
                    kind: deadline::Kind::Inbound,
                });
                // SAFETY: the same generation and resident remain initialized.
                unsafe {
                    heap::raw::Source::replace::<true>(
                        &mut self.entries,
                        position as usize,
                        (key, next),
                    );
                }
            }
            position => {
                let next = self.new_recv(key, now, window);
                // SAFETY: the new generation owns this physical index and resets its resident.
                unsafe {
                    heap::raw::Source::replace::<false>(
                        &mut self.entries,
                        position as usize,
                        (key, next),
                    );
                }
            }
        }
    }

    pub(in crate::client) fn clear<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &types::Control<'w, 'd, ID, W>,
    ) where
        'd: 'w,
        ID: 'w,
    {
        let key = source.key();
        match unsafe { self.entries.position(key) } {
            u32::MAX => *unsafe { self.entries.resident_mut(key) } = Lane::EMPTY,
            position if unsafe { self.entries.heap_value(position as usize) }.0 == key => {
                *unsafe { self.entries.resident_mut(key) } = Lane::EMPTY;
                // SAFETY: clear retires only this exact initialized generation.
                unsafe {
                    heap::raw::Source::remove(&mut self.entries, position as usize);
                }
            }
            _ => {}
        }
    }

    pub(in crate::client) fn closing<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &types::Control<'w, 'd, ID, W>,
        now: clock::Moment<'d>,
        window: Positive,
    ) where
        'd: 'w,
        ID: 'w,
    {
        let key = source.key();
        match unsafe { self.entries.position(key) } {
            u32::MAX => {
                let next = self.new_fixed(key, deadline::Fixed::Send, now.clamp_add(window));
                // SAFETY: the empty source lane reserves one position in the same domain.
                unsafe {
                    heap::raw::Source::append(&mut self.entries, (key, next));
                }
            }
            position if unsafe { self.entries.heap_value(position as usize) }.0 == key => {
                let at = match unsafe { self.entries.resident(key) }.fixed
                    [deadline::Fixed::Send.index()]
                {
                    Some(at) => at,
                    None => now.clamp_add(window),
                };
                let next = self.new_fixed(key, deadline::Fixed::Send, at);
                // SAFETY: closing keeps the current generation and its original send deadline.
                unsafe {
                    heap::raw::Source::replace::<true>(
                        &mut self.entries,
                        position as usize,
                        (key, next),
                    );
                }
            }
            position => {
                let next = self.new_fixed(key, deadline::Fixed::Send, now.clamp_add(window));
                // SAFETY: the source generation replaces the same physical lane.
                unsafe {
                    heap::raw::Source::replace::<false>(
                        &mut self.entries,
                        position as usize,
                        (key, next),
                    );
                }
            }
        }
    }

    pub(in crate::client) fn arm_at<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &types::Control<'w, 'd, ID, W>,
        kind: deadline::Fixed,
        at: clock::Deadline<'d>,
    ) where
        'd: 'w,
        ID: 'w,
    {
        self.arm(source.key(), kind, at);
    }

    pub(in crate::client) fn try_new(capacity: table::Capacity) -> Result<Self, heap::Error> {
        Ok(Self {
            entries: heap::raw::Capacity::try_new(capacity.count())?.repeat(Lane::EMPTY)?,
        })
    }

    pub(in crate::client) fn earliest(&self) -> Option<clock::Deadline<'d>> {
        // SAFETY: this book retains the original initialized heap prefix.
        Some(unsafe { self.entries.heap_first() }?.1.at)
    }

    pub(in crate::client) fn pop_expired(
        &mut self,
        now: clock::Moment<'d>,
    ) -> Option<Expired<'_, 'd, ID>> {
        // SAFETY: this book retains the original initialized heap prefix.
        if unsafe { self.entries.heap_first() }?.1.at > now {
            return None;
        }
        // SAFETY: the initialized minimum is expired; removal retains this book
        // exclusively until its exact lane is resolved or reinserted.
        let (key, priority) = unsafe { heap::raw::Source::remove(&mut self.entries, 0) };
        Some(Expired {
            book: self,
            key,
            priority,
        })
    }
}

impl<'a, 'd, ID: Identity> Expired<'a, 'd, ID> {
    pub(in crate::client) fn key(&self) -> pool::Key<'d, ID> {
        self.key
    }

    pub(in crate::client) fn kind(&self) -> deadline::Kind {
        self.priority.kind
    }

    /// Retires the complete connection lane.
    pub(in crate::client) fn clear(self) {
        // SAFETY: the popped key and exclusive book loan retain this resident.
        *unsafe { self.book.entries.resident_mut(self.key) } = Lane::EMPTY;
    }

    fn commit_next(self) {
        if let Some(next) = unsafe { self.book.entries.resident(self.key) }.next() {
            // SAFETY: pop removed this exact index; this exclusive book loan
            // preserves its one spare position and initialized resident.
            unsafe {
                heap::raw::Source::append(&mut self.book.entries, (self.key, next));
            }
        }
    }
}

impl<'d, ID: Identity> Expired<'_, 'd, ID> {
    /// Resolves a quiescent inbound policy without extending its idle origin.
    pub(in crate::client) fn cancel_recv(self) {
        // SAFETY: the popped key and exclusive book loan retain this resident.
        unsafe { self.book.entries.resident_mut(self.key) }.reception = None;
        self.commit_next();
    }

    /// Re-evaluates the popped inbound deadline under the same exact key. A
    /// result that is still expired retires the lane for the caller's close;
    /// only a future deadline is restored to the heap.
    pub(in crate::client) fn rearm_recv(
        self,
        now: clock::Moment<'d>,
        seen: Option<clock::Moment<'d>>,
        window: Positive,
    ) -> Rearm {
        // SAFETY: the popped key and exclusive book loan retain this resident.
        let lane = unsafe { self.book.entries.resident_mut(self.key) };
        let since = lane.recv_since(now, seen);
        let at = since.clamp_add(window);
        if at <= now {
            *lane = Lane::EMPTY;
            return Rearm::Expired;
        }
        lane.arm_recv(since, at);
        self.commit_next();
        Rearm::Future
    }
}

const _: () = {
    assert!(
        mem::size_of::<Lane<'static>>()
            <= (deadline::Fixed::COUNT + 1) * mem::size_of::<Option<clock::Deadline<'static>>>()
                + mem::size_of::<Option<clock::Moment<'static>>>()
    );
    if usize::BITS == 64 {
        assert!(mem::size_of::<Book<'static, KeyTag<0>>>() == 4 * mem::size_of::<usize>());
    }
};
