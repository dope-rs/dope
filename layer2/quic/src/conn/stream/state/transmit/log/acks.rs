use crate::conn::output::control;
use crate::conn::stream::state::resident::sides;
use crate::conn::stream::state::transmit::log::NodeTag;
use crate::conn::stream::{
    event::queue,
    state::transmit::{log, queue::recycle::Recycle},
};
use crate::conn::{self, stream::state::State};
use crate::stream::{
    Recv,
    release::{self, Observer},
    send::admit,
};
use crate::wire::stream::Id;
use o3::depot::arena::slab::key;

pub(in crate::conn) fn acknowledge<
    'd,
    B: Recv,
    J: Copy,
    E: release::Sink<J>,
    const TRACKED: usize,
>(
    state: &mut State<'d, B>,
    events: &mut queue::Pending,
    effects: &mut conn::Effects<TRACKED>,
    handle: key::Handle<NodeTag>,
    ctrl: &mut control::State,
    evidence: &mut E,
    identity: J,
) {
    let State {
        resident: registry,
        transmit,
        ..
    } = state;
    let Some(pending) = log::raw::Pending::take(&mut transmit.deliveries, handle) else {
        return;
    };
    let Some(sender) = pending.acknowledge(&mut transmit.map, events, effects, evidence, identity)
    else {
        return;
    };
    let id = sender.id();
    let Some((key, _)) = registry.find::<true>(id) else {
        return;
    };
    let slot = sender.entry.handle().index();
    if sides::State::<true>::new(registry)
        .remove(key, id, slot)
        .is_none()
    {
        return;
    }
    sender
        .entry
        .retire(Recycle::new(ctrl, &mut transmit.deliveries));
    state.retire_send(events, id, ctrl);
}

pub(in crate::conn) fn retire_reset<'d, B: Recv, J: Copy, E: release::Sink<J>>(
    state: &mut State<'d, B>,
    events: &mut queue::Pending,
    id: Id,
    ctrl: &mut control::State,
    evidence: &mut E,
    identity: J,
) -> Result<(), conn::Error> {
    let State {
        resident: registry,
        transmit,
        ..
    } = state;
    let Some((key, sender)) = transmit.map.bind(id, registry) else {
        return Ok(());
    };
    if !sender.state().is_reset() {
        return Err(crate::conn::Error::Internal);
    }
    let slot = sender.entry.handle().index();
    if sides::State::<true>::new(registry)
        .remove(key, id, slot)
        .is_none()
    {
        return Ok(());
    }
    sender
        .entry
        .retire(Recycle::new(ctrl, &mut transmit.deliveries));
    state.retire_send(events, id, ctrl);
    if let Some(observer) = evidence.receipts() {
        observer.release(
            identity,
            Default::default(),
            admit::Source::new(id),
            release::Cause::ResetAcked,
        );
    }
    Ok(())
}
