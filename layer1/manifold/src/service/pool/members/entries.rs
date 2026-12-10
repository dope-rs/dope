use o3::depot::{arena::slab::key, array, queue::round::set};

use crate::service::{
    self, pool,
    pool::members::{Queue, Record, Records},
};

enum Vacant<'a, I, A> {
    Free(set::Vacant<'a, Record<I, A>, pool::Member>),
    Reuse(set::Occupied<'a, Record<I, A>, pool::Member, key::Generation<{ u32::MAX }>>),
}

/// Each address in a nonempty proven publication has an immutable socket-address identity.
pub(super) fn try_apply<I: Eq, A, const N: usize, const UNIQUE: bool>(
    records: &mut Records<I, A>,
    incoming: &mut service::Published<I, A, N, UNIQUE>,
    prior: usize,
    preserve: bool,
    queue: &mut Queue<'_>,
    retired: &mut array::Vec<pool::MemberKey, N>,
) -> Result<usize, service::Reconcile> {
    let peers = &mut incoming.0.endpoints;
    let mut keep = [const { None }; N];
    let mut spare = array::Vec::<_, N>::new();
    let mut retained = 0;
    let mut first = 0;
    let actual = peers.len();
    let mut slots = records.entries();
    while retained + retired.len() < prior || retained + spare.len() < actual {
        let Some(entry) = slots.next() else { break };
        let free = match entry {
            set::Entry::Vacant(entry) => Vacant::Free(entry),
            set::Entry::Occupied(entry) => {
                if entry.get().is_desired() {
                    while UNIQUE && first < retained && keep[first].is_some() {
                        first += 1;
                    }
                    let holes = UNIQUE && first != retained;
                    let mut pending = peers.iter().zip(&mut keep).skip(first);
                    if let Some((_, target)) = pending.find(|(peer, target)| {
                        (!holes || target.is_none()) && &entry.get().id == peer.id()
                    }) {
                        let previous = target.replace(entry);
                        if !UNIQUE && let Some(previous) = previous {
                            let key = previous.key();
                            let index =
                                retired.partition_point(|member| member.0.index() < key.index());
                            remember(retired, pool::MemberKey(key));
                            retired[index..].rotate_right(1);
                        } else {
                            retained += 1;
                        }
                        continue;
                    }
                    remember(retired, pool::MemberKey(entry.key()));
                }
                if preserve && entry.get().health.owners != 0 {
                    continue;
                }
                match entry.try_reuse() {
                    Ok(entry) => Vacant::Reuse(entry),
                    Err(_) => continue,
                }
            }
        };
        if let Some(slot) = spare.vacancy() {
            slot.insert(free);
        }
    }
    let limit = retained + spare.len();
    if actual > limit {
        return Err(service::Reconcile::Capacity { actual, limit });
    }
    let mut spare = spare.drain();
    for (value, prior) in peers.drain().zip(&mut keep) {
        match prior.take() {
            Some(mut entry) => {
                entry.get_mut().addr = value.into_parts().1;
                if let set::State::Ready(entry) = entry.state() {
                    entry.requeue();
                }
            }
            None => {
                let Some(entry) = spare.next() else {
                    unreachable!("vacant")
                };
                let (id, addr) = value.into_parts();
                entry.insert(Record::new(id, addr), queue);
            }
        }
    }
    Ok(retained)
}

fn remember<const N: usize>(retired: &mut array::Vec<pool::MemberKey, N>, member: pool::MemberKey) {
    if retired.push(member).is_err() {
        unreachable!("members")
    }
}

impl<I, A> Vacant<'_, I, A> {
    fn insert(self, value: Record<I, A>, queue: &mut Queue<'_>) {
        match self {
            Self::Free(entry) => {
                let entry = entry.insert(value);
                entry.insert();
            }
            Self::Reuse(mut entry) => {
                queue.release(&mut entry);
                let entry = entry.replace(value).0;
                match entry.state() {
                    set::State::Idle(entry) => {
                        entry.insert();
                    }
                    set::State::Ready(entry) => {
                        entry.requeue();
                    }
                }
            }
        }
    }
}
