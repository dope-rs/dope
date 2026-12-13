use crate::network::conn::slot::types::Access as _;
use crate::network::{
    conn::egress,
    listener::{
        conn::{Spec, deadline::Kind, write::Context},
        writer::{flow, state, timers::Schedule},
    },
};
pub(super) fn cancel_idle<'d, X: Spec<'d>>(
    context: &mut Context<'_, '_, '_, 'd, X>,
    pending: egress::Pending,
) {
    cancel::<X>(context.source, context.state, context.schedule, pending);
}

pub(super) fn cancel<'d, X: Spec<'d>>(
    source: &crate::Control<'_, 'd, X::Id, X::Wire, X::Native>,
    state: &state::State<'d, X::Id, X::Body, X::Tag>,
    schedule: &mut Schedule<'d, X::Id>,
    pending: egress::Pending,
) {
    if matches!(
        flow::classify(&source.send_status(), state, pending),
        flow::Flow::Clear
    ) {
        schedule.cancel(source, Kind::Send);
    }
}
