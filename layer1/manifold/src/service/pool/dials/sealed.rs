use crate::{
    client::attempt,
    service::pool::{
        Target,
        dials::{Chain, Dial, Dials, Held, Queue, Retiring, Stage},
    },
};
use dope_core::driver::route::Identity;

/// Queued rows own a successor; active rows own a target.
pub(super) union Value<'d, ID: Identity> {
    pub(super) next: Option<attempt::Id<'d, ID>>,
    pub(super) target: Target,
}

pub(super) fn active<'d, ID: Identity>(
    dial: &Dial<'d, ID>,
    key: attempt::Id<'d, ID>,
) -> Option<(Stage, Target)> {
    if dial.epoch != key.generation() {
        return None;
    }
    let stage = dial.stage?;
    // SAFETY: submission and connection install the target with the active stage.
    Some((stage, unsafe { dial.value.target }))
}

pub(in crate::service::pool) struct Front<'a, 'd, ID: Identity> {
    pub(in crate::service::pool) chain: Chain<'d, ID>,
    dial: &'a mut Dial<'d, ID>,
}

type Next<'a, 'd, ID, T> = (Front<'a, 'd, ID>, Option<&'a Held<'d, ID, T>>);

pub(in crate::service::pool) fn front<'a, 'd, ID: Identity, T: dope_net::Transport>(
    owner: &'a mut Dials<'d, ID, T>,
) -> Option<Next<'a, 'd, ID, T>> {
    let (chain, plan) = match &owner.ready {
        Queue::Open(Some(chain)) => (*chain, None),
        Queue::Deferred(held) => (held.chain, Some(held)),
        Queue::Open(None) | Queue::Rejected(_) => return None,
    };
    // SAFETY: only initialization or retirement in this fixed backing issues a FIFO link.
    let dial = unsafe {
        owner
            .records
            .get_unchecked_mut(chain.front.index().into_usize())
    };
    Some((Front { chain, dial }, plan))
}

pub(in crate::service::pool) fn submit<'d, ID: Identity>(
    front: Front<'_, 'd, ID>,
    target: Target,
) -> Option<Chain<'d, ID>> {
    let Front { chain, dial } = front;
    // SAFETY: front lent the queued head. Submission consumes the loan before replacing its link.
    let next = unsafe { dial.value.next };
    dial.value = Value { target };
    dial.stage = Some(Stage::Submitted);
    Some(Chain {
        front: next?,
        ..chain
    })
}

pub(in crate::service::pool) fn requeue<ID: Identity, T: dope_net::Transport>(
    dial: Retiring<'_, '_, ID, T>,
    present: bool,
) {
    let Retiring { owner, key } = dial;
    // SAFETY: retiring admitted this active row and retained the exclusive owner.
    let row = unsafe { owner.records.get_unchecked_mut(key.index().into_usize()) };
    row.stage = None;
    owner.active -= 1;
    let tail = match &mut owner.ready {
        Queue::Open(chain) => chain.as_mut(),
        Queue::Deferred(Held { chain, .. }) => Some(chain),
        Queue::Rejected(_) => {
            owner.refresh(present);
            return;
        }
    };
    if let Some(front) = key.next() {
        row.epoch = front.generation();
        row.value = Value { next: None };
        let back = front.index();
        if let Some(chain) = tail {
            // SAFETY: the current FIFO tail names a queued row in this owner's backing.
            let last = unsafe { owner.records.get_unchecked_mut(chain.back.into_usize()) };
            last.value = Value { next: Some(front) };
            chain.back = back;
        } else {
            owner.ready = Queue::Open(Some(Chain { front, back }));
        }
        owner.needs_poll = present;
    } else {
        owner.depleted = Some(key);
        owner.refresh(present);
    }
}
