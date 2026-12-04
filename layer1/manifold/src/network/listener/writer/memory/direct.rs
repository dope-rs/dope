use o3::buffer::storage;
use std::cell::UnsafeCell;
use std::{
    mem::{self, MaybeUninit},
    pin,
    ptr::{self, NonNull},
};

use crate::network::{
    conn::{
        Consumed, event,
        pool::pending,
        slot::{
            transmit::{direct, outcome},
            types,
        },
    },
    wire,
};
use dope_core::{
    driver::{self, result, route::Identity},
    io::{socket::msg, transfer, transfer::progress},
};
use dope_net::link::egress::data;
use o3::{
    buffer::{bytes::bounded, resident},
    depot::array,
    mem::slot,
};

use crate::network::listener::{
    self, conn,
    handler::Disposition,
    writer::{memory, state},
};

pub(in crate::network::listener) struct Progress(State);

enum State {
    Active(Active),
    Failed(Fault),
    Rejected(event::SendFailure<result::SubmitError>),
}

struct Active {
    motion: Motion,
    sent: progress::State,
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub(in crate::network::listener::writer) enum Motion {
    Empty,
    Done,
    Ready,
    Waiting,
    Consumed,
}

#[derive(Clone, Copy)]
struct Fault {
    offset: transfer::Len,
    length: transfer::Len,
    remaining: transfer::Len,
}

impl Progress {
    pub(in crate::network::listener) fn new(total: transfer::NonZero) -> Self {
        Self(State::Active(Active {
            motion: Motion::Ready,
            sent: progress::State::new(transfer::Len::from_nonzero(total)),
        }))
    }

    pub(in crate::network::listener::writer) fn error(&self) -> Option<conn::Transmit> {
        match &self.0 {
            State::Active(_) => None,
            State::Failed(fault) => Some(fault.transmit()),
            State::Rejected(failure) => Some(conn::Transmit::Rejected(*failure)),
        }
    }

    pub(in crate::network::listener::writer) fn complete(
        &mut self,
        done: Consumed,
    ) -> Option<Disposition> {
        let State::Active(active) = &mut self.0 else {
            return Some(Disposition::Closed);
        };
        let amount = done.into_len();
        if amount == active.sent.left() {
            return Some(Disposition::Sent);
        }
        if let Err(fault) = active.extend(amount.nonzero()?) {
            self.0 = State::Failed(fault);
            return Some(Disposition::Closed);
        }
        None
    }

    pub(in crate::network::listener::writer) fn motion(&self) -> Motion {
        match &self.0 {
            State::Active(active) if !active.sent.is_empty() => active.motion,
            State::Active(_) => Motion::Done,
            State::Failed(_) | State::Rejected(_) => Motion::Empty,
        }
    }
}

impl Active {
    fn extend(&mut self, amount: transfer::NonZero) -> Result<(), Fault> {
        self.sent = self
            .sent
            .try_extend(transfer::Len::from_nonzero(amount))
            .map_err(|cause| Fault::new(self.sent.len(), cause.requested(), cause.available()))?;
        Ok(())
    }
}

impl Fault {
    fn new(offset: transfer::Len, length: transfer::Len, left: transfer::Len) -> Self {
        Self {
            offset,
            length,
            remaining: left,
        }
    }

    const fn transmit(self) -> conn::Transmit {
        conn::Transmit::Payload {
            offset: self.offset,
            length: self.length,
            remaining: self.remaining,
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Fault>() == 3 * mem::size_of::<transfer::Len>());
    assert!(mem::size_of::<Motion>() == mem::size_of::<u8>());
};

pub(in crate::network::listener) struct Direct<'d, B: data::raw::Payload<'d>, K: Copy> {
    pub(in crate::network::listener) home: memory::DirectSlot<'d, B, K>,
    pub(in crate::network::listener) body: Option<transfer::NonZero>,
    pub(in crate::network::listener) progress: Progress,
}

impl<'d, B: data::raw::Payload<'d>, K: Copy> Direct<'d, B, K> {
    pub(in crate::network::listener::writer) fn retire<'a, ID: Identity>(
        &mut self,
        arena: &'a mut memory::Arena<'d, ID, B, K>,
    ) -> (
        Option<NonNull<UnsafeCell<memory::Flight<B, K, B::Position>>>>,
        Option<slot::Occupied<'a, (B, MaybeUninit<K>)>>,
    ) {
        let body = match self.body.take() {
            Some(_) => {
                let storage = unsafe { self.home.home.as_ref() }.get();
                // SAFETY: native retirement ended the last reader. This original
                // Arena loan excludes reuse until the body loan is consumed.
                Some(unsafe { slot::raw::Vacant::new(&mut (*storage).source).assume_init() })
            }
            None => None,
        };
        let home = unsafe { ptr::read(&self.home) };
        let fixed = arena.release(home);
        (fixed, body)
    }
}

const _: () = assert!(
    mem::size_of::<Direct<'static, storage::Shared<resident::State<'static>>, ()>>()
        == 4 * mem::size_of::<usize>()
);

pub(in crate::network::listener) fn advance_send<'w, 'd: 'w, ID: Identity, W, B, K>(
    source: &mut types::Control<'w, 'd, ID, W>,
    send: &mut state::Send<'d, B, K>,
    slots: &crate::Flights<'d, ID>,
    pending: pending::Handle<'_, 'd, ID>,
    driver: &mut driver::Local<'d>,
) -> outcome::Progress
where
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
{
    let Some(direct) = send.direct() else {
        return outcome::Progress::Idle;
    };
    let State::Active(active) = &mut direct.progress.0 else {
        return outcome::Progress::Idle;
    };
    let flight =
        unsafe { pin::Pin::new_unchecked(&mut *direct.home.home.as_ref().get()) }.project();
    let left = active.sent.left();
    let storage = flight.header.into_ref().as_slice();
    let header = |len: transfer::Len| {
        let start = active.sent.len().into_raw();
        // SAFETY: admission checked header + body. From confirmed progress,
        // the left bytes before the body are initialized in this header.
        unsafe {
            let slice = storage
                .get_unchecked(start..start + len.into_raw())
                .assume_init_ref();
            let bytes = bounded::raw::Input::new(slice);
            transfer::View::from_prefix(bytes.into_prefix())
        }
    };
    let handoff = match direct.body {
        None => {
            // SAFETY: the resident Flight keeps its pinned header through
            // completion or native quiescence, including partial writes.
            unsafe { direct::raw::submit(source, header(left), slots, driver) }
        }
        Some(body) => {
            let body = transfer::Len::from_nonzero(body);
            let (mut sent, offset, mut count) =
                if let Some(sent) = progress::State::from_tail(left, body) {
                    let prefix = header(sent.len());
                    // SAFETY: the Flight pins the initialized prefix through native retirement.
                    flight.iovecs[0].write(unsafe { msg::raw::Iovec::retain(prefix.as_slice()) });
                    (
                        sent,
                        transfer::Len::ZERO,
                        array::Len::<{ listener::IOV_CAP }>::ONE,
                    )
                } else {
                    (
                        progress::State::new(left),
                        body.abs_diff(left),
                        array::Len::ZERO,
                    )
                };
            if !sent.is_empty() {
                // SAFETY: body admission initialized this source and its checkpoint.
                let payload = &unsafe { flight.source.assume_init_ref() }.0;
                // SAFETY: accepted total and confirmed progress bound the offset.
                // Speculative scatter does not advance the confirmed checkpoint.
                let mut chunks = unsafe {
                    payload.resume(
                        flight.position.assume_init_mut(),
                        data::Offset::from_len(offset),
                    )
                };
                while let Some(vacant) = count.vacancy() {
                    let left = sent.left();
                    if left.is_zero() {
                        break;
                    }
                    let Some(chunk) = sent.scatter(&mut chunks) else {
                        let extent = transfer::Len::prefix(payload.len(), transfer::Len::MAX);
                        direct.progress.0 =
                            State::Failed(Fault::new(extent.abs_diff(left), extent, left));
                        source.io().close();
                        return outcome::Progress::Idle;
                    };
                    // SAFETY: the Flight retains this source through native retirement.
                    let iovec = unsafe { msg::raw::Iovec::retain(chunk.bytes()) };
                    vacant.get_mut(flight.iovecs).write(iovec);
                    count = vacant.commit();
                }
            }
            // SAFETY: the resident Flight pins the initialized message,
            // descriptors and all their backing through completion or quiescence.
            unsafe {
                let message = msg::raw::Vectored::retain((
                    &mut *flight.message,
                    &*flight.iovecs,
                    count,
                    sent.len(),
                ));
                direct::raw::submit(source, message, slots, driver)
            }
        }
    };
    let (progress, consumed) = handoff.into_parts();
    match (progress, consumed.into_len().nonzero()) {
        (outcome::Progress::Rejected(error), _) => {
            direct.progress.0 = State::Rejected(event::SendFailure::Direct(error));
            source.discard();
        }
        (outcome::Progress::Submitted, None) => active.motion = Motion::Ready,
        (
            outcome::Progress::Idle | outcome::Progress::Ended | outcome::Progress::Discarded,
            None,
        ) => {
            active.motion = Motion::Waiting;
        }
        (state, Some(amount)) => match active.extend(amount) {
            Ok(()) => {
                active.motion = if matches!(state, outcome::Progress::Submitted) {
                    Motion::Consumed
                } else {
                    Motion::Ready
                };
            }
            Err(fault) => direct.progress.0 = State::Failed(fault),
        },
    }
    pending.wait_send(source.send_status().is_waiting());
    progress
}
