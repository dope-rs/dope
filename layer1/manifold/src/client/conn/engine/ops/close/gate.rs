use crate::{
    client::{
        app,
        close::{Directive, Reason},
        conn::{self, claim, engine},
    },
    network::{
        conn::{slot::types, state::Closing},
        wire,
    },
};
use dope_core::driver::{self, route::Identity};
use std::ops::ControlFlow;

pub(in crate::client::conn::engine) fn ready<'w, 'd: 'w, ID, N, W>(
    app: &N,
    slot: &engine::Slot<'w, 'd, ID, N, W>,
    driver: &mut driver::Local<'d>,
) -> Option<Reason>
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
    N: app::Application<'w, 'd, W, ID>,
{
    if !slot.state.closing.is_withdrawn() {
        let (mode, ready) = slot.close_status()?;
        if !ready {
            return None;
        }
        if mode == Closing::Drain
            && let Some(active) = &slot.state.phase
            && matches!(
                app.fence(
                    conn::Id::from_key(slot.key()),
                    &active.conn.conn_state,
                    driver.region_token(),
                ),
                app::Fence::Pending,
            )
        {
            return None;
        }
    }
    slot.state.closing.reason()
}

pub(in crate::client::conn::engine) fn take_urgency<
    'w,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w,
>(
    control: &mut types::Control<'w, 'd, ID, W>,
    closing: &mut conn::Closing,
) -> claim::Urgency {
    let urgency = closing.take_urgency();
    if matches!(urgency, claim::Urgency::Immediate) {
        control.discard(closing.cause());
    }
    urgency
}

pub(in crate::client::conn::engine) fn apply<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    control: &mut types::Control<'w, 'd, ID, W>,
    closing: &mut conn::Closing,
    rule: Directive,
) -> (bool, claim::Urgency) {
    let decision = apply_rule(closing, rule);
    if matches!(decision.1, claim::Urgency::Immediate) {
        control.discard(closing.cause());
    }
    decision
}

fn apply_rule(closing: &mut conn::Closing, rule: Directive) -> (bool, claim::Urgency) {
    let claimed =
        conn::Closing::apply(closing.state.get_mut(), rule).phase == conn::ClosePhase::Claimed;
    (claimed, closing.take_urgency())
}

pub(in crate::client::conn::engine) fn request<
    'w,
    'd: 'w,
    ID: Identity + 'd,
    W: wire::Spec + 'd,
    N: app::Application<'w, 'd, W, ID>,
>(
    app: &N,
    control: &mut types::Control<'w, 'd, ID, W>,
    closing: &mut conn::Closing,
) -> ControlFlow<()> {
    if let Some((claimed, urgency)) = requested(app, control, closing) {
        if matches!(urgency, claim::Urgency::Immediate) {
            control.discard(closing.cause());
            return ControlFlow::Break(());
        }
        if claimed {
            return ControlFlow::Break(());
        }
    }
    ControlFlow::Continue(())
}

pub(in crate::client::conn::engine) fn requested<'w, 'd: 'w, ID, W, N>(
    app: &N,
    control: &types::Control<'w, 'd, ID, W>,
    closing: &mut conn::Closing,
) -> Option<(bool, claim::Urgency)>
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
    N: app::Application<'w, 'd, W, ID>,
{
    let rule = app.take_close(conn::Id::from_key(control.key()))?;
    control.io().wake_target().wake();
    Some(apply_rule(closing, rule))
}
