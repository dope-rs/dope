use crate::network::conn::setup::Native;
use dope_core::dope_sys::io::reactor::{complete::flags::Flow, event::kind};
use dope_core::driver::route::{self, Identity};

use crate::network::{
    conn::{event, slot::types},
    wire,
};

pub(crate) fn observe<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
    control: &mut types::Control<'w, 'd, ID, W, impl Native<'d>>,
    token: route::Erased<'d, kind::Recv>,
    flow: Flow,
) -> Result<bool, event::Disposition> {
    let close = control.is_recv_done();
    let Some(seen) = control.engine.recv.observe(token, flow, close) else {
        return Err(event::Disposition::Drop);
    };
    let arm = if seen.probe {
        control
            .engine
            .settle_probe()
            .map_err(event::Disposition::Stale)?;
        control.engine.recv.is_armable(close)
    } else {
        seen.rearm.is_needed()
    };
    admitted(control, arm)
}

pub(crate) fn replay<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
    control: &types::Control<'w, 'd, ID, W, impl Native<'d>>,
) -> Result<bool, event::Disposition> {
    admitted(
        control,
        control.engine.recv.is_armable(control.is_recv_done()),
    )
}

fn admitted<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
    control: &types::Control<'w, 'd, ID, W, impl Native<'d>>,
    arm: bool,
) -> Result<bool, event::Disposition> {
    if control.is_recv_done() {
        return Err(
            if control.io().is_closing() && !control.engine.recv.is_armed() {
                event::Disposition::Parked(event::ParkRecv::Closing)
            } else {
                event::Disposition::Drop
            },
        );
    }
    Ok(arm)
}
