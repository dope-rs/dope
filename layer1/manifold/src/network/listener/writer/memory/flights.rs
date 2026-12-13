use crate::client::conn::Transmit;
use crate::network::listener::sealed::Arena;
use crate::network::{
    conn::{
        Cause, event,
        pool::pending,
        setup::Native,
        slot::{
            transmit::{Invalid, direct::sealed, outcome},
            types::Access as _,
        },
    },
    listener::{
        self, Frame, Path,
        conn::{
            self, NativeEgress,
            write::{self, End},
        },
        handler::Disposition,
        writer::state::{self, Active, Motion},
    },
    wire::{self, send::reclaim::Proof},
};
use dope_core::{
    driver::{self, route::Identity, schedule::app},
    io::{transfer, transfer::progress},
};
use dope_net::link::egress::data;
use o3::{base::cell::region, depot::arena::pool::recycle};
use std::{mem, ops::ControlFlow};

type Token<'d> = region::Token<region::Identity<'d, 1>>;
type Step = (ControlFlow<()>, Result<Motion, conn::Transmit>);

pub(in crate::network) struct Submission<
    's,
    'w,
    'd: 'w,
    ID: Identity,
    W: wire::Spec + 'w,
    I,
    N,
    const ADMITTED: bool,
>(
    &'s mut crate::Control<'w, 'd, ID, W, N>,
    I,
    &'s crate::Flights<'d, ID>,
);

impl<'s, 'w, 'd: 'w, ID: Identity, W: wire::Spec + 'w, I, N, const ADMITTED: bool>
    Submission<'s, 'w, 'd, ID, W, I, N, ADMITTED>
{
    pub(in crate::network) fn into_parts(
        self,
    ) -> (
        &'s mut crate::Control<'w, 'd, ID, W, N>,
        I,
        &'s crate::Flights<'d, ID>,
    ) {
        (self.0, self.1, self.2)
    }
}

pub(in crate::network::listener) struct DirectSlot<'d, ID: Identity, B, K, S = ()>(
    pub(in crate::network::listener) recycle::Home<'d, Path<ID>, Frame, (B, K), S>,
);

enum Input<'d, ID: Identity, B, K> {
    Header(DirectSlot<'d, ID, B, K>),
    Body(DirectSlot<'d, ID, B, K, recycle::Live>, transfer::NonZero),
}

pub(in crate::network::listener) struct Direct<'d, ID: Identity, B, K> {
    input: Input<'d, ID, B, K>,
    pub(in crate::network::listener::writer) progress: Result<Active, conn::Transmit>,
}

impl<'d, ID: Identity, B: data::Payload<'d>, K: Copy> DirectSlot<'d, ID, B, K> {
    pub(in crate::network::listener) fn resume<'w, W: wire::Spec + 'd, N: Native<'d>>(
        egress: &mut NativeEgress<'_, 'w, 'd, ID, W, B, K, N>,
        arena: &mut Arena<'d, ID, B, K, N>,
        driver: &mut driver::Local<'d>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
    {
        let state::State::Direct(direct) = &mut egress.state.send.state else {
            return ControlFlow::Continue(());
        };
        let Ok(active) = &mut direct.progress else {
            return ControlFlow::Continue(());
        };
        let result = match &mut direct.input {
            Input::Header(slot) => {
                let bytes = slot.0.view(&arena.direct).get_ref().0.prefix();
                let start = active.sent.len().into_raw();
                match bytes.try_get(start..bytes.as_slice().len()) {
                    Ok(suffix) => {
                        let view = transfer::View::from_prefix(suffix);
                        let offer =
                            Submission::<ID, W, _, _, false>(egress.source, view, egress.slots);
                        let handoff = sealed::submit(offer, driver);
                        advance::<ID, W>(egress.source, egress.pending, &mut active.sent, handoff)
                    }
                    Err(_) => invalid(egress.source, active.sent.len()),
                }
            }
            Input::Body(slot, body) => slot.submit::<_, _, false>(
                *body,
                &mut active.sent,
                arena,
                (egress.source, egress.slots, egress.pending),
                driver,
            ),
        };
        match result.1 {
            Ok(motion) => active.motion = motion,
            Err(error) => direct.progress = Err(error),
        }
        result.0
    }

    pub(in crate::network::listener) fn prefix<
        'turn,
        X: conn::Spec<'d, Id = ID, Body = B, Tag = K>,
    >(
        self,
        context: &mut write::Context<'turn, '_, '_, 'd, X>,
        work: app::Lease<'turn, 'd>,
        end: End,
    ) -> Result<(), (Self, app::Lease<'turn, 'd>)> {
        let (header, _) = self.0.view(&context.writes.direct).get_ref();
        let Some(view) = transfer::View::from_prefix(header.prefix()).nonempty() else {
            return Err((self, work));
        };
        let mut sent = progress::State::new(view.len());
        let offer = Submission::<ID, X::Wire, _, _, true>(context.source, view, context.slots);
        let handoff = sealed::submit(offer, context.driver);
        let (next, motion) =
            advance::<ID, X::Wire>(context.source, *context.pending, &mut sent, handoff);
        *context.state = Input::Header(self).flight(sent, motion);
        submitted(context, work, end, next, motion.is_ok());
        Ok(())
    }

    pub(in crate::network::listener) fn release<'a>(
        send: &mut state::Send<'d, ID, B, K>,
        arena: &'a mut Arena<'d, ID, B, K, impl Native<'d>>,
        cause: Disposition,
        token: &mut Token<'d>,
    ) -> (Disposition, Option<listener::Body<'a, B, K>>) {
        let body = match mem::replace(&mut send.state, state::State::Idle) {
            state::State::Direct(direct) => match direct.input {
                Input::Header(slot) => {
                    send.homes.home = arena.release(slot, token);
                    None
                }
                Input::Body(slot, _) => Some(arena.retire(slot, &mut send.homes.home, token)),
            },
            state::State::Idle | state::State::Failed(_) => {
                if let (ControlFlow::Break(home), _) = send.homes.slots(&arena.direct) {
                    arena.unbind(home, token);
                }
                None
            }
        };
        (cause, body)
    }
}

impl<'d, ID: Identity, B: data::Payload<'d>, K: Copy> DirectSlot<'d, ID, B, K, recycle::Live> {
    pub(in crate::network::listener) fn start<
        'turn,
        X: conn::Spec<'d, Id = ID, Body = B, Tag = K>,
    >(
        mut self,
        context: &mut write::Context<'turn, '_, '_, 'd, X>,
        lengths: write::Pair,
        work: app::Lease<'turn, 'd>,
        end: End,
    ) {
        let (total, body) = lengths.into_parts();
        let mut sent = progress::State::new(transfer::Len::from_nonzero(total));
        let (next, motion) = self.submit::<X::Wire, _, true>(
            body,
            &mut sent,
            context.writes,
            (context.source, context.slots, *context.pending),
            context.driver,
        );
        *context.state = Input::Body(self, body).flight(sent, motion);
        submitted(context, work, end, next, motion.is_ok());
    }

    fn submit<'w, W: wire::Spec + 'd, N: Native<'d>, const ADMITTED: bool>(
        &mut self,
        body: transfer::NonZero,
        cursor: &mut progress::State,
        arena: &mut Arena<'d, ID, B, K, N>,
        (source, slots, pending): (
            &mut crate::Control<'w, 'd, ID, W, N>,
            &crate::Flights<'d, ID>,
            pending::Handle<'_, 'd, ID>,
        ),
        driver: &mut driver::Local<'d>,
    ) -> Step
    where
        'd: 'w,
    {
        let (storage, payload) = self.0.parts(&arena.direct);
        let (header, message) = storage.get_mut();
        let left = cursor.left();
        let body = transfer::Len::from_nonzero(body);
        let mut message = message.prefix(left);
        let offset = if left.is_greater(body) {
            let bytes = header.prefix();
            let suffix = if ADMITTED {
                bytes
            } else {
                let start = cursor.len().into_raw();
                let Ok(suffix) = bytes.try_get(start..bytes.as_slice().len()) else {
                    return invalid(source, cursor.len());
                };
                suffix
            };
            let _ = message.append(suffix.as_slice());
            transfer::Len::ZERO
        } else if ADMITTED {
            transfer::Len::ZERO
        } else {
            body.abs_diff(left)
        };
        let handoff = 'submit: {
            if ADMITTED || !message.left().is_zero() {
                let Some(chunks) = payload.0.resume(data::Offset::from_len(offset)) else {
                    return invalid(source, offset);
                };
                if let Some(view) = message.body(chunks, W::SendStorage::<'w>::RETAINS_DIRECT_INPUT)
                {
                    let offer = Submission::<ID, W, _, _, ADMITTED>(source, view, slots);
                    break 'submit sealed::submit(offer, driver);
                }
            }
            let offer = Submission::<ID, W, _, _, ADMITTED>(source, message.finish(), slots);
            sealed::submit(offer, driver)
        };
        advance::<ID, W>(source, pending, cursor, handoff)
    }
}

impl<'d, ID: Identity, B, K> Input<'d, ID, B, K> {
    fn flight(
        self,
        sent: progress::State,
        motion: Result<Motion, conn::Transmit>,
    ) -> state::State<'d, ID, B, K> {
        state::State::Direct(Direct {
            input: self,
            progress: motion.map(|motion| Active { motion, sent }),
        })
    }
}

fn submitted<'turn, 'd, X: conn::Spec<'d>>(
    context: &mut write::Context<'turn, '_, '_, 'd, X>,
    work: app::Lease<'turn, 'd>,
    end: End,
    next: ControlFlow<()>,
    active: bool,
) {
    if active {
        context
            .schedule
            .ensure_send(context.source, context.driver.driver_ref());
    }
    context.commit(work, end, next);
}

fn invalid<'w, 'd: 'w, ID: Identity, W: wire::Spec + 'd>(
    source: &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
    offset: transfer::Len,
) -> Step {
    source.discard(Cause::Transport);
    (
        ControlFlow::Continue(()),
        Err(conn::Transmit::Send(Transmit::Invalid(Invalid::Cursor {
            offset,
        }))),
    )
}

fn advance<'w, 'd: 'w, ID: Identity, W: wire::Spec + 'd>(
    source: &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
    pending: pending::Handle<'_, 'd, ID>,
    cursor: &mut progress::State,
    handoff: outcome::Handoff<<W::SendStorage<'w> as Proof>::Credit>,
) -> Step {
    let (progress, consumed) = handoff.into_parts();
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
