use crate::conn::output::control;
use crate::conn::output::delivery;
use crate::conn::stream::state::State;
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
    let local = state.local();
    state.receive.map.drain(
        local,
        &state.local_initiated,
        &state.receive.initial_stream_data,
        ctrl,
        left,
    )
}
