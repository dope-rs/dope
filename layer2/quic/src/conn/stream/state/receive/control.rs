use crate::conn::output::control;
use crate::conn::output::delivery;
use crate::conn::stream::state::{State, streams};
use crate::stream;
use crate::wire::stream::Direction;

pub(in crate::conn) fn drain<'d, B: stream::Recv>(
    state: &mut State<'d, B>,
    ctrl: &mut control::State,
    left: usize,
) -> Result<(), control::Admission> {
    let mut left = left.min(ctrl.storage.available().get());
    if let Some(limit) = state.receive.connection_window.pending() {
        if left == 0 {
            return Ok(());
        }
        ctrl.storage.try_queue(
            &mut state.receive.max_data,
            delivery::Control::MaxData(limit),
        )?;
        left -= 1;
    }

    for dir in Direction::ALL {
        if !state.receive.map.meta().has_stream(dir) {
            continue;
        }
        if left == 0 {
            return Ok(());
        }
        let owner = dir.bind_mut(&mut state.peer_initiated.max_streams);
        ctrl.storage.try_queue(
            owner,
            delivery::Control::MaxStreams(dir, *dir.bind(&state.peer_initiated.max)),
        )?;
        state.receive.map.meta.clear_stream(dir);
        left -= 1;
    }

    if left == 0 {
        return Ok(());
    }
    let allowed = state.local_initiated.all_allowed();
    let mut work = state.receive.map.core.work().min(left);
    while left != 0 && work != 0 {
        work -= 1;
        let local = state.local();
        let recv = &mut state.receive;
        let Some(mut slot) = recv.map.front() else {
            break;
        };
        let id = slot.id();
        if !allowed
            && !state
                .local_initiated
                .allows(streams::Relative::new(id, local))
        {
            slot.move_to_back();
            continue;
        }
        if slot.has_credit() {
            let stream = streams::Relative::new(id, local);
            let base = recv.initial_stream_data.credit(stream);
            slot.try_credit(base, ctrl)?;
            left -= 1;
        }

        if left != 0 && slot.try_stop(ctrl)? {
            left -= 1;
        }

        if slot.has_deferred() {
            break;
        }
        slot.deactivate();
    }
    Ok(())
}
