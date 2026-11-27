use dope_core::{
    driver::{route, route::Identity},
    io::event::batch::Flow,
};

use crate::network::{
    connection::{event, slot::types},
    wire,
};

pub(crate) fn observe<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
    control: &mut types::Control<'w, 'd, ID, W>,
    token: route::Erased<'d, route::kind::Recv>,
    flow: Flow,
) -> Result<bool, event::Disposition> {
    let close = control.is_recv_done();
    let Some(seen) = control.engine.operations.observe_recv(token, flow, close) else {
        return Err(event::Disposition::Drop);
    };
    let arm = if seen.is_probe() {
        control
            .engine
            .settle_probe()
            .map_err(event::Disposition::Stale)?;
        control.engine.operations.recv.is_armable(close)
    } else {
        seen.rearm().is_needed()
    };
    admitted(control, arm)
}

pub(crate) fn replay<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
    control: &types::Control<'w, 'd, ID, W>,
) -> Result<bool, event::Disposition> {
    admitted(
        control,
        control
            .engine
            .operations
            .recv
            .is_armable(control.is_recv_done()),
    )
}

fn admitted<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
    control: &types::Control<'w, 'd, ID, W>,
    arm: bool,
) -> Result<bool, event::Disposition> {
    if control.is_recv_done() {
        return Err(
            if control.is_closing() && !control.engine.operations.recv.is_armed() {
                event::Disposition::Parked(event::ParkRecv::Closing)
            } else {
                event::Disposition::Drop
            },
        );
    }
    Ok(arm)
}
