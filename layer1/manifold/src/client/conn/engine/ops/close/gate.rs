use crate::{
    client::{
        app,
        close::{Directive, Reason},
        conn::{self, claim, engine},
    },
    network::{
        conn::slot::types::{self, CloseGate, Readiness},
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
        if matches!(slot.close_due(CloseGate::Immediate), Readiness::Waiting) {
            return None;
        }
        if slot.io().is_draining()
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
        control.discard();
    }
    urgency
}

pub(in crate::client::conn::engine) fn apply<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    control: &mut types::Control<'w, 'd, ID, W>,
    closing: &mut conn::Closing,
    rule: Directive,
) -> (bool, claim::Urgency) {
    let claimed =
        conn::Closing::apply(closing.state.get_mut(), rule).phase == conn::ClosePhase::Claimed;
    (claimed, take_urgency(control, closing))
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
    let Some(rule) = app.take_close(conn::Id::from_key(control.key())) else {
        return ControlFlow::Continue(());
    };
    control.io().wake_target().wake();
    let (claimed, urgency) = apply(control, closing, rule);
    if claimed || matches!(urgency, claim::Urgency::Immediate) {
        ControlFlow::Break(())
    } else {
        ControlFlow::Continue(())
    }
}
