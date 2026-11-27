//! Demand-backed packet recovery journals.

pub(in crate::conn::output) use pools::Pools;
pub(in crate::conn) use table::Table;
pub(in crate::conn::output) use window::Window;

pub(super) mod controls;
pub(in crate::conn::output) mod raw;
pub(in crate::conn::output) mod stack;
pub(in crate::conn) mod streams;
mod table;

mod pools;
mod window;

use crate::conn;
use crate::conn::output::control::{encode, revision};
use crate::conn::output::{Count, control, delivery};
use crate::conn::stream::state::{receive, transmit::log::journal};
use crate::conn::wire::path;
use crate::stream;
use crate::wire::packet::header;
use o3::depot::{
    array::{self, init},
    capacity,
    index::Access,
};
use std::{marker, mem, num::NonZero, time};

/// Carrier upper bounds derived from one bounded packet plan.
#[derive(Clone, Copy)]
pub(in crate::conn::output) struct Demand {
    controls: Count,
    streams: Count,
}

/// One non-duplicable carrier insertion admitted by a reservation.
pub(in crate::conn) struct Slot<'a, Tag>(marker::PhantomData<fn(&'a Tag) -> &'a Tag>);

impl<'a, Tag> Slot<'a, Tag> {
    /// # Safety
    /// The head belongs to the original pool of this admitted insertion.
    pub(in crate::conn::output::journals) unsafe fn push<T: Copy>(
        self,
        slab: &mut &'a mut stack::raw::Slab<T, Tag>,
        head: &mut stack::Head<Tag>,
        value: T,
    ) {
        let Self(marker::PhantomData) = self;
        let state = slab.block.state_mut();
        let index = if state.free == u16::MAX {
            state.live
        } else {
            state.free
        };
        let pointer = unsafe { slab.block.as_mut_ptr().add(usize::from(index)) };
        let state = slab.block.state_mut();
        if state.free != u16::MAX {
            state.free = unsafe { (*pointer).assume_init_ref().next };
        }
        unsafe {
            pointer.write(mem::MaybeUninit::new(stack::raw::Node {
                value,
                next: head.index,
            }))
        };
        head.index = index;
        state.live += 1;
    }
}

pub(in crate::conn) struct Supply<Tag>(marker::PhantomData<fn(Tag) -> Tag>);

pub(in crate::conn) struct Slots<'a, T, Tag> {
    values: init::IntoIter<'a, T>,
    tag: marker::PhantomData<fn(&'a Tag) -> &'a Tag>,
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::conn::output) struct Transmission(u8);

pub(in crate::conn::output) struct Packet {
    pub(in crate::conn::output) transmission: Transmission,
    pub(in crate::conn::output::journals) carriers: Carriers,
    pub(in crate::conn::output) pn: header::Number,
    pub(in crate::conn::output) sent_time: time::Instant,
    pub(in crate::conn::output) bytes_sent: usize,
    pub(in crate::conn::output) crypto: Option<delivery::CryptoKey>,
}

pub(in crate::conn::output::journals) struct Carriers {
    controls: stack::Head<controls::Tag>,
    streams: stack::Head<streams::Tag>,
}

impl Packet {
    fn flight(&self) -> u128 {
        if self.transmission.is_flight() {
            self.bytes_sent as u128
        } else {
            0
        }
    }

    pub(in crate::conn::output) fn new(
        tx: Transmission,
        pn: header::Number,
        sent: time::Instant,
        bytes: usize,
    ) -> Self {
        Self {
            transmission: tx,
            carriers: Carriers {
                controls: stack::Head::new(),
                streams: stack::Head::new(),
            },
            pn,
            sent_time: sent,
            bytes_sent: bytes,
            crypto: None,
        }
    }
}

impl Demand {
    pub(in crate::conn::output) const fn counts(self) -> (Count, Count) {
        (self.controls, self.streams)
    }
}

impl<Tag> Supply<Tag> {
    pub(in crate::conn) fn consume<'a, T>(
        self,
        values: init::IntoIter<'a, T>,
    ) -> Slots<'a, T, Tag> {
        Slots {
            values,
            tag: marker::PhantomData,
        }
    }
}

impl<'a, T, Tag> Iterator for Slots<'a, T, Tag> {
    type Item = (T, Slot<'a, Tag>);

    fn next(&mut self) -> Option<Self::Item> {
        self.values
            .next()
            .map(|value| (value, Slot(marker::PhantomData)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.values.size_hint()
    }
}

impl<T, Tag> Slots<'_, T, Tag> {
    pub(in crate::conn) fn as_mut_slice(&mut self) -> &mut [T] {
        self.values.as_mut_slice()
    }
}

impl Transmission {
    const EARLY_DATA: u8 = 1 << 0;
    const ACK_ELICITING: u8 = 1 << 1;
    const IN_FLIGHT: u8 = 1 << 2;
    const ACK_AFTER: u8 = 1 << 3;

    pub(in crate::conn::output) fn new(early: bool, elicits: bool, flight: bool) -> Self {
        Self(
            (u8::from(early) * Self::EARLY_DATA)
                | (u8::from(elicits) * Self::ACK_ELICITING)
                | (u8::from(flight) * Self::IN_FLIGHT),
        )
    }

    pub(in crate::conn::output) fn is_early(self) -> bool {
        self.0 & Self::EARLY_DATA != 0
    }

    pub(in crate::conn::output) fn is_eliciting(self) -> bool {
        self.0 & Self::ACK_ELICITING != 0
    }

    pub(in crate::conn::output) fn is_flight(self) -> bool {
        self.0 & Self::IN_FLIGHT != 0
    }

    pub(in crate::conn::output) fn has_ack_after(self) -> bool {
        self.0 & Self::ACK_AFTER != 0
    }

    pub(in crate::conn::output::journals) fn set_ack_after(&mut self) {
        self.0 |= Self::ACK_AFTER;
    }
}

const _: () = {
    assert!(mem::size_of::<Demand>() == 2);
    assert!(mem::size_of::<Slot<'static, controls::Tag>>() == 0);
    assert!(mem::size_of::<Supply<controls::Tag>>() == 0);
    assert!(mem::size_of::<Transmission>() == 1);
    assert!(mem::size_of::<Packet>() == 48);
};

pub(in crate::conn) struct Entry<'a> {
    packet: &'a mut Packet,
    controls: &'a mut stack::raw::Slab<revision::Key, controls::Tag>,
    streams: &'a mut stack::raw::Slab<delivery::StreamKey, streams::Tag>,
    scope: marker::PhantomData<fn(&'a ()) -> &'a ()>,
}

impl<'a> Entry<'a> {
    pub(in crate::conn::output) fn bytes(&self) -> usize {
        self.packet.bytes_sent
    }

    fn new(
        packet: &'a mut Packet,
        controls: &'a mut stack::raw::Slab<revision::Key, controls::Tag>,
        streams: &'a mut stack::raw::Slab<delivery::StreamKey, streams::Tag>,
    ) -> Self {
        Self {
            packet,
            controls,
            streams,
            scope: marker::PhantomData,
        }
    }

    pub(in crate::conn::output) fn push_control(
        &mut self,
        slot: Slot<'a, controls::Tag>,
        handle: revision::Key,
    ) {
        // SAFETY: the consumed slot is one element of this packet's bounded
        // control supply. Its invariant scope binds it to this exact pool.
        unsafe {
            slot.push(
                &mut self.controls,
                &mut self.packet.carriers.controls,
                handle,
            )
        };
    }

    pub(in crate::conn) fn push_stream(
        &mut self,
        slot: Slot<'a, streams::Tag>,
        handle: delivery::StreamKey,
    ) {
        // SAFETY: the consumed slot is one element of this packet's bounded
        // stream supply. Its invariant scope binds it to this exact pool.
        unsafe { slot.push(&mut self.streams, &mut self.packet.carriers.streams, handle) };
    }
}

const _: () = assert!(std::mem::size_of::<Entry<'static>>() == 3 * std::mem::size_of::<usize>());

#[must_use]
pub(in crate::conn::output) struct Reserve<'a, 'd, B: stream::Recv> {
    table: &'a mut Table,
    controls: &'a mut array::Vec<encode::Written, { conn::PACKET_CONTROL_CAPACITY }>,
    streams: journal::Scope<'a, 'd>,
    control: &'a mut control::Pending,
    receive: &'a mut receive::State<B>,
    peer: &'a mut conn::stream::Peer,
    local: &'a mut path::local::State,
    epoch: conn::Epoch,
    pn: header::Number,
    next: NonZero<usize>,
}

impl<'a, 'd, B: stream::Recv> Reserve<'a, 'd, B> {
    pub(in crate::conn::output) fn try_new(
        table: &'a mut Table,
        controls: &'a mut array::Vec<encode::Written, { conn::PACKET_CONTROL_CAPACITY }>,
        streams: journal::Scope<'a, 'd>,
        control: &'a mut control::Pending,
        receive: &'a mut receive::State<B>,
        peer: &'a mut conn::stream::Peer,
        local: &'a mut path::local::State,
        epoch: conn::Epoch,
        pn: header::Number,
    ) -> Result<Self, (capacity::Reason, Demand)> {
        let demand = Demand {
            controls: Count::new(controls.extent()),
            streams: Count::new(streams.extent()),
        };
        let next = match table.try_reserve(epoch, pn, demand) {
            Ok(next) => next,
            Err(reason) => return Err((reason, demand)),
        };
        Ok(Self {
            table,
            controls,
            streams,
            control,
            receive,
            peer,
            local,
            epoch,
            pn,
            next,
        })
    }

    pub(in crate::conn::output) fn controls(&self) -> &[encode::Written] {
        self.controls.as_slice()
    }

    pub(in crate::conn::output) fn streams(&self) -> &[journal::Entry] {
        self.streams.entries()
    }

    pub(in crate::conn::output) fn table(&self) -> &Table {
        self.table
    }

    pub(in crate::conn::output) fn commit(
        self,
        tx: Transmission,
        now: time::Instant,
        bytes: usize,
        crypto: Option<delivery::CryptoKey>,
    ) {
        let Self {
            table,
            controls,
            streams,
            control,
            receive,
            peer,
            local,
            epoch,
            pn,
            next,
        } = self;
        let (window, pools, len, flight) = table.parts(epoch);
        let capacity = window.block.extent().get();
        let state = window.block.state_mut();
        let physical = state.physical(capacity, state.len.get());
        // SAFETY: admission reserved this vacant tail and retains its table
        // exclusively until all carriers are installed and the length is published.
        let packet = unsafe {
            (&mut *window.block.as_mut_ptr().add(physical)).write(Packet::new(tx, pn, now, bytes))
        };
        packet.crypto = crypto;
        let charged = packet.flight();
        let mut writer = pools.entry(packet);
        streams.write(Supply(marker::PhantomData), &mut writer);
        let mut controls = Supply(marker::PhantomData).consume(controls.drain());
        while let Some((delivery, slot)) = controls.next() {
            let sent = delivery.sent();
            let live = Access::into_live(raw::Selected {
                owner: &mut *control,
                selected: delivery,
            });
            let live =
                unsafe { live.map(|(owner, key)| ((owner.owner, owner.selected.state()), key)) };
            let handle = control::journal::commit(live, receive, peer);
            // SAFETY: the reservation holds the original encoded stores;
            // each deletion updates every unread position receipt before advancing.
            unsafe {
                encode::raw::Sent::into(
                    sent,
                    control,
                    local,
                    controls.as_mut_slice(),
                    writer.bytes(),
                )
            };
            writer.push_control(slot, handle);
        }
        *len = next.get();
        *flight += charged;
        let state = window.block.state_mut();
        state.len = capacity::Count::new(state.len.raw() + 1);
    }
}
