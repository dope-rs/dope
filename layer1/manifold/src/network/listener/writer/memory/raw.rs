use crate::network::{
    conn::{
        egress, event,
        pool::{Key, pending},
        slot::{
            transmit::{direct, outcome},
            types,
        },
    },
    listener::{
        self,
        writer::{
            memory,
            state::{self, Fault, Motion, Progress},
        },
    },
    wire,
};
use dope_core::{
    driver::{self, route::Identity},
    io::{socket::msg, transfer, transfer::progress},
};
use dope_net::link::egress::data;
use o3::{
    buffer::{
        bytes::bounded,
        resident::{self, bound},
        storage,
    },
    depot::array,
    mem::{self, slot},
};
use std::{
    mem::{MaybeUninit, size_of},
    pin, ptr,
};

/// # Safety
/// The key is the vacancy admitted from the same mounted listener and its fixed lane extent.
pub(in crate::network::listener) unsafe fn home<'d, ID, B, K>(
    arena: &memory::Arena<'d, ID, B, K>,
    key: Key<'d, ID>,
) -> Option<memory::DirectSlot<'d, B, K>>
where
    ID: Identity,
    B: data::raw::Payload<'d>,
    K: Copy,
{
    let memory::Supply::Fixed(cells) = &arena.direct else {
        return None;
    };
    Some(memory::DirectSlot {
        home: ptr::NonNull::from(unsafe { cells.get_unchecked(key.index().into_usize()) }),
    })
}

pub(in crate::network::listener) struct Direct<'d, B: data::raw::Payload<'d>, K: Copy> {
    pub(in crate::network::listener::writer) home: memory::DirectSlot<'d, B, K>,
    pub(in crate::network::listener::writer) body: Option<transfer::NonZero>,
    pub(in crate::network::listener::writer) progress: Progress,
}

type Retired<'a, 'd, B, K> = (
    Option<memory::DirectSlot<'d, B, K>>,
    Option<slot::Occupied<'a, (B, MaybeUninit<K>)>>,
);

impl<'d, B: data::raw::Payload<'d>, K: Copy> Direct<'d, B, K> {
    pub(in crate::network::listener) fn begin_body<S, G, const BRANCH: u8>(
        send: &mut state::Send<'d, B, K>,
        home: memory::DirectSlot<'d, B, K>,
        value: slot::Occupied<'_, (egress::NonEmpty<S, G>, K)>,
    ) where
        G: bound::Bound,
        S: mem::raw::Convert<B, BRANCH>,
    {
        let total = value.0.geometry().wire();
        let (body, tag) = value.into_inner();
        // SAFETY: this claim exclusively owns the unused fixed or pooled flight.
        let flight = unsafe { &mut *home.home.as_ref().get() };
        flight.source.write((
            <S as mem::raw::Convert<B, BRANCH>>::into(body.into_inner()),
            MaybeUninit::new(tag),
        ));
        flight.position.write(B::Position::default());
        send.begin(home, total, Some(total));
    }

    pub(in crate::network::listener::writer) fn retire<'a, ID: Identity>(
        &mut self,
        arena: &'a mut memory::Arena<'d, ID, B, K>,
    ) -> Retired<'a, 'd, B, K> {
        let body = match self.body.take() {
            Some(_) => {
                let storage = unsafe { self.home.home.as_ref() }.get();
                // SAFETY: native retirement ended the last reader. This original
                // Arena loan excludes reuse until the body loan is consumed.
                Some(unsafe { slot::raw::Vacant::new(&mut (*storage).source).assume_init() })
            }
            None => None,
        };
        let fixed = arena.release(memory::DirectSlot {
            home: self.home.home,
        });
        (fixed, body)
    }
}

const _: () = assert!(
    size_of::<Direct<'static, storage::Shared<resident::State<'static>>, ()>>()
        == 4 * size_of::<usize>()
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
    let Progress::Active(active) = &mut direct.progress else {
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
                        direct.progress =
                            Progress::Failed(Fault::new(extent.abs_diff(left), extent, left));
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
            direct.progress = Progress::Rejected(event::SendFailure::Direct(error));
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
            Err(fault) => direct.progress = Progress::Failed(fault),
        },
    }
    pending.wait_send(source.send_status().is_waiting());
    progress
}
