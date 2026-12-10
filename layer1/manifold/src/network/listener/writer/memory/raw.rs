use crate::client::conn::Transmit;
use crate::network::listener::handler::Disposition;
use crate::network::wire::send::reclaim::Proof;
use crate::network::{
    conn::{
        Cause, egress, event,
        pool::pending,
        setup::Native,
        slot::{
            transmit::{direct, outcome},
            types,
        },
    },
    listener::{
        self,
        conn::{self, NativeEgress, write::End},
        writer::{
            memory,
            state::{self, Active, Motion},
            timers::Schedule,
        },
    },
    wire,
};
use dope_core::{
    driver::{self, route::Identity, schedule::app},
    io::{transfer, transfer::progress},
};
use dope_net::link::egress::data;
use o3::{
    buffer::{self, bytes::bounded, resident::bound},
    depot::array,
    mem::{self, slot},
};
use std::{cell::UnsafeCell, mem::MaybeUninit, ops::ControlFlow, pin, ptr};

pub(crate) struct DirectSlot<'d, B: data::raw::Payload<'d>, K: Copy> {
    pub(in crate::network::listener) home:
        ptr::NonNull<UnsafeCell<memory::Flight<B, K, B::Position>>>,
}

#[repr(C)]
pub(in crate::network::listener) struct Lengths<B, H> {
    total: transfer::NonZero,
    body: B,
    header: H,
}

#[derive(Clone, Copy)]
pub(in crate::network::listener) struct Empty;

impl From<Empty> for Option<transfer::NonZero> {
    fn from(Empty: Empty) -> Self {
        None
    }
}

impl From<Empty> for transfer::Len {
    fn from(Empty: Empty) -> Self {
        Self::ZERO
    }
}

impl Lengths<Empty, Empty> {
    pub(in crate::network::listener) const fn prefix(len: memory::NonZero) -> Self {
        Self {
            total: len.transfer(),
            body: Empty,
            header: Empty,
        }
    }
}

impl Lengths<transfer::NonZero, Empty> {
    pub(in crate::network::listener) const fn body(len: transfer::NonZero) -> Self {
        Self {
            total: len,
            body: len,
            header: Empty,
        }
    }
}

impl Lengths<transfer::NonZero, transfer::Len> {
    /// # Safety
    /// The total is the checked sum of the initialized prefix and this body.
    pub(in crate::network::listener) const unsafe fn pair(
        total: transfer::NonZero,
        header: memory::Len,
        body: transfer::NonZero,
    ) -> Self {
        Self {
            total,
            body,
            header: header.transfer(),
        }
    }
}

impl<'d, B: data::raw::Payload<'d>, K: Copy> DirectSlot<'d, B, K> {
    /// # Safety
    /// The caller holds the admitted unpublished direct write.
    pub(in crate::network::listener) unsafe fn flight(
        home: &mut mem::raw::Storage<Self>,
    ) -> &mut memory::Flight<B, K, B::Position> {
        unsafe { home.project_mut().flight_at() }
    }

    /// # Safety
    /// This admitted direct slot has no native reader.
    pub(in crate::network::listener) unsafe fn flight_at(
        &mut self,
    ) -> &mut memory::Flight<B, K, B::Position> {
        unsafe { &mut *self.home.as_ref().get() }
    }

    pub(in crate::network::listener) fn resume<'w, ID: Identity, W: wire::Spec + 'd>(
        egress: &mut NativeEgress<'_, 'w, 'd, ID, W, B, K, impl Native<'d>>,
        driver: &mut driver::Local<'d>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
    {
        let send = &mut egress.state.send;
        let state::State::Direct(direct) = &mut send.state else {
            return ControlFlow::Continue(());
        };
        let Ok(active) = &mut direct.progress else {
            return ControlFlow::Continue(());
        };
        // SAFETY: the direct phase retains its fixed or pooled slot.
        let home = unsafe { send.home.project_mut() };
        let (next, motion) = unsafe {
            home.submit::<_, _, false>(
                (direct.body, Empty),
                &mut active.sent,
                egress.source,
                egress.slots,
                egress.pending,
                driver,
            )
        };
        match motion {
            Ok(motion) => active.motion = motion,
            Err(error) => direct.progress = Err(error),
        }
        next
    }
    /// # Safety
    /// The caller retains the open source and vacant slot selected together at admission.
    pub(in crate::network::listener) unsafe fn start<
        'w,
        ID: Identity,
        W: wire::Spec + 'd,
        N: Native<'d>,
    >(
        egress: &mut NativeEgress<'_, 'w, 'd, ID, W, B, K, N>,
        arena: &listener::raw::Arena<'d, ID, B, K, N>,
        lengths: Lengths<impl Copy + Into<Option<transfer::NonZero>>, impl Into<transfer::Len>>,
        driver: &mut driver::Local<'d>,
        schedule: &mut Schedule<'d, ID>,
        work: app::Lease<'_, 'd>,
        end: impl Into<End>,
    ) {
        let Lengths {
            total,
            body,
            header,
        } = lengths;
        let mut sent = progress::State::new(transfer::Len::from_nonzero(total));
        // SAFETY: admission retains the open connection and its vacant send slot.
        // The initial cursor covers the nonempty total.
        let (next, motion) = unsafe {
            egress.state.send.home.project_mut().submit::<_, _, true>(
                (body, header),
                &mut sent,
                egress.source,
                egress.slots,
                egress.pending,
                driver,
            )
        };
        let body = body.into();
        let complete = W::IDENTITY.is_some() && sent.is_empty();
        egress.state.send.state = if complete {
            if body.is_none() {
                // SAFETY: the native call consumed the entire prefix and retained no flight.
                unsafe { arena.release(&mut egress.state.send.home) };
            }
            state::State::Sent {
                body: body.is_some(),
            }
        } else {
            if motion.is_ok() {
                schedule.ensure_send(egress.source, driver.driver_ref());
            }
            state::State::Direct(Direct {
                body,
                progress: motion.map(|motion| Active { motion, sent }),
            })
        };
        let _permit = work.commit();
        end.into().apply(egress.source);
        if !complete && next.is_continue() {
            egress.pending.wake();
        }
    }

    /// # Safety
    /// This admitted slot is vacant and exclusively held until native submission.
    pub(in crate::network::listener) unsafe fn write_body<S, G, const BRANCH: u8>(
        &mut self,
        value: slot::Occupied<'_, (egress::NonEmpty<S, G>, K)>,
    ) -> transfer::NonZero
    where
        G: bound::Bound,
        S: mem::raw::Convert<B, BRANCH>,
    {
        let total = value.0.geometry().wire();
        let (body, tag) = value.into_inner();
        // SAFETY: this claim exclusively owns the unused fixed or pooled flight.
        let flight = unsafe { &mut *self.home.as_ref().get() };
        flight.source.write((
            <S as mem::raw::Convert<B, BRANCH>>::into(body.into_inner()),
            MaybeUninit::new(tag),
        ));
        flight.position.write(B::Position::default());
        total
    }
}

pub(in crate::network::listener) struct Direct {
    pub(in crate::network::listener::writer) body: Option<transfer::NonZero>,
    pub(in crate::network::listener::writer) progress: Result<Active, conn::Transmit>,
}

impl<'d, B: data::raw::Payload<'d>, K: Copy> DirectSlot<'d, B, K> {
    /// # Safety
    /// Native readers have retired and `body` identifies the initialized payload in this slot.
    pub(in crate::network::listener::writer) unsafe fn retire<'a, ID>(
        home: &mut mem::raw::Storage<Self>,
        body: bool,
        arena: &'a mut listener::raw::Arena<'d, ID, B, K, impl Native<'d>>,
    ) -> Option<listener::Body<'a, B, K>>
    where
        ID: Identity,
    {
        let source = body.then(|| {
            let storage = unsafe { home.project().home.as_ref().get() };
            unsafe { &raw mut (*storage).source }
        });
        // SAFETY: there is no value loan while the pool recycles its entry.
        unsafe { arena.release(home) };
        // SAFETY: the exclusive arena loan prevents reuse while the initialized body is returned.
        source.map(|source| unsafe { slot::raw::Vacant::new(&mut *source).assume_init() })
    }
}

impl<'d, B: data::raw::Payload<'d>, K: Copy> DirectSlot<'d, B, K> {
    /// # Safety
    /// `ADMITTED` requires the open, vacant reservation and its initial nonempty cursor.
    unsafe fn submit<'w, ID: Identity, W: wire::Spec + 'd, const ADMITTED: bool>(
        &mut self,
        (body, init): (
            impl Into<Option<transfer::NonZero>>,
            impl Into<transfer::Len>,
        ),
        cursor: &mut progress::State,
        source: &mut types::Control<'w, 'd, ID, W, impl Native<'d>>,
        slots: &crate::Flights<'d, ID>,
        pending: pending::Handle<'_, 'd, ID>,
        driver: &mut driver::Local<'d>,
    ) -> (ControlFlow<()>, Result<Motion, conn::Transmit>)
    where
        'd: 'w,
    {
        let flight = unsafe { pin::Pin::new_unchecked(&mut *self.home.as_ref().get()) }.project();
        let left = cursor.left();
        let storage = flight.header.into_ref().as_slice();
        let header = |len: transfer::Len| {
            let start = if ADMITTED { 0 } else { cursor.len().into_raw() };
            // SAFETY: admission checked header + body. From confirmed progress,
            // the left bytes before the body are initialized in this header.
            unsafe {
                storage
                    .get_unchecked(start..start + len.into_raw())
                    .assume_init_ref()
            }
        };
        let handoff = match body.into() {
            None if ADMITTED => {
                // SAFETY: the admitted initial cursor covers a nonempty ABI-bounded
                // header, and its resident flight pins it through quiescence.
                unsafe {
                    let view = transfer::View::from_chunk(buffer::raw::Chunk::new(header(left)));
                    direct::raw::submit::<_, _, _, ADMITTED, _>(source, view, slots, driver)
                }
            }
            None => {
                // SAFETY: the resident flight pins the bounded header through quiescence.
                unsafe {
                    let bytes = bounded::raw::Input::new(header(left));
                    let view = transfer::View::from_prefix(bytes.into_prefix());
                    direct::raw::submit::<_, _, _, ADMITTED, _>(source, view, slots, driver)
                }
            }
            Some(body) => 'submit: {
                let body = transfer::Len::from_nonzero(body);
                let (mut sent, offset, prefix) = if ADMITTED {
                    let sent = progress::State::new(body);
                    (sent, transfer::Len::ZERO, init.into().nonzero())
                } else if let Some(sent) = progress::State::from_tail(left, body) {
                    let prefix = sent.len().nonzero();
                    (sent, transfer::Len::ZERO, prefix)
                } else {
                    (progress::State::new(left), body.abs_diff(left), None)
                };
                let mut count = match prefix {
                    Some(prefix) => {
                        // SAFETY: the positive prefix names initialized header bytes.
                        let chunk = unsafe {
                            buffer::raw::Chunk::<{ transfer::MAX_BYTES }>::new(header(
                                transfer::Len::from_nonzero(prefix),
                            ))
                        };
                        flight.message.insert(array::Vacancy::at::<0>(), chunk)
                    }
                    None => array::Len::ZERO,
                };
                if ADMITTED || !sent.is_empty() {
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
                        let Some(left) = sent.left().nonzero() else {
                            break;
                        };
                        // SAFETY: resume borrowed the admitted body suffix. Its
                        // cursor and budget advance by the same bytes each time.
                        let input = unsafe {
                            buffer::raw::Input::from_parts((&mut sent, &mut chunks), left)
                        };
                        let chunk = progress::State::take(input);
                        if W::SendStorage::<'w>::RETAINS_DIRECT_INPUT
                            && sent.is_empty()
                            && count.is_empty()
                        {
                            // SAFETY: this span covers the entire suffix and the
                            // resident payload outlives native retirement.
                            break 'submit unsafe {
                                let view = transfer::View::from_chunk(chunk);
                                direct::raw::submit::<_, _, _, ADMITTED, _>(
                                    source, view, slots, driver,
                                )
                            };
                        }
                        count = flight.message.insert(vacant, chunk);
                    }
                }
                // SAFETY: admission bounds the body remainder inside the original
                // suffix. Its difference is the exact prefix pinned by this flight.
                unsafe {
                    use o3::base::num::bounded::raw::U32;
                    let offered = left.into_raw().unchecked_sub(sent.left().into_raw());
                    let offered = transfer::Len::from(U32::from_proven(offered as u32));
                    let message = flight.message.retain(count, offered);
                    direct::raw::submit::<_, _, _, ADMITTED, _>(source, message, slots, driver)
                }
            }
        };
        let (progress, consumed) = match handoff {
            Ok(handoff) => handoff.into_parts(),
            Err(error) => {
                source.discard(Cause::transport(error));
                return (
                    ControlFlow::Continue(()),
                    Err(conn::Transmit::Send(Transmit::Io(
                        event::SendFailure::Direct(error),
                    ))),
                );
            }
        };
        let result = 'credit: {
            let (next, empty, part) = match progress {
                outcome::Progress::Submitted => {
                    (ControlFlow::Break(()), Motion::Ready, Motion::Consumed)
                }
                outcome::Progress::Rejected(error) => {
                    source.discard(Cause::Capacity);
                    break 'credit (
                        ControlFlow::Continue(()),
                        Err(conn::Transmit::Send(Transmit::Rejected(
                            event::SendFailure::Direct(error),
                        ))),
                    );
                }
                _ => (ControlFlow::Continue(()), Motion::Waiting, Motion::Ready),
            };
            let motion = match consumed.into_len().nonzero() {
                Some(amount) => {
                    state::extend(cursor, transfer::Len::from_nonzero(amount)).map(|next| {
                        *cursor = next;
                        part
                    })
                }
                None => Ok(empty),
            };
            (next, motion)
        };
        pending.wait_send::<W>(source.send_status().is_waiting());
        result
    }
}

impl<'d, B: data::raw::Payload<'d>, K: Copy> DirectSlot<'d, B, K> {
    pub(in crate::network::listener) fn release<'a, ID: Identity, const DETACH: bool>(
        send: &mut state::Send<'d, B, K>,
        arena: &'a mut listener::raw::Arena<'d, ID, B, K, impl Native<'d>>,
        cause: Disposition,
    ) -> (Disposition, Option<listener::Body<'a, B, K>>) {
        let (kind, flight) = match &send.state {
            state::State::Direct(direct) => (cause, Some(direct.body.is_some())),
            state::State::Sent { body } => (Disposition::Sent, body.then_some(true)),
            state::State::Failed(_) | state::State::Idle => {
                if DETACH {
                    // SAFETY: the detached row has no native reader or direct body.
                    unsafe { arena.detach(&mut send.home) };
                }
                return (cause, None);
            }
        };
        // SAFETY: the retiring phase supplies the exact initialized body and has no native reader.
        let body = flight.and_then(|body| unsafe { Self::retire(&mut send.home, body, arena) });
        send.state = state::State::Idle;
        if DETACH {
            send.home = mem::raw::Storage::new(());
        }
        (kind, body)
    }
}

/// # Safety
/// `credit` belongs to this direct slot's selected native submission.
pub(in crate::network::listener) unsafe fn complete<'a, 'w, 'd: 'w, ID, W, B, K>(
    send: &mut state::Send<'d, B, K>,
    credit: <W::SendStorage<'w> as Proof>::Completed,
    arena: &'a mut listener::raw::Arena<'d, ID, B, K, impl Native<'d>>,
) -> Option<(Disposition, Option<listener::Body<'a, B, K>>)>
where
    ID: Identity,
    W: wire::Spec + 'w,
    B: data::raw::Payload<'d>,
    K: Copy,
{
    use crate::network::wire::send::reclaim::raw::Completion as _;

    let state::State::Direct(direct) = &mut send.state else {
        return Some((Disposition::Closed, None));
    };
    let failure = match &mut direct.progress {
        Ok(active) => {
            // SAFETY: this cursor supplied the unchanged prefix of the selected flight.
            if unsafe { credit.advance(&mut active.sent) }.is_continue() {
                return None;
            }
            None
        }
        Err(error) => Some(*error),
    };
    // SAFETY: the native flight ended, and this direct phase owns the selected body.
    let body = unsafe { DirectSlot::retire(&mut send.home, direct.body.is_some(), arena) };
    let (state, kind) = match failure {
        Some(error) => (state::State::Failed(error), Disposition::Closed),
        None => (state::State::Idle, Disposition::Sent),
    };
    send.state = state;
    Some((kind, body))
}
