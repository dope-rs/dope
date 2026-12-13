use o3::{
    base::Either,
    depot::{arena::slab::key, array, heap::keyed, map::Entry, queue::round::set},
};

use crate::service::{
    self, pool,
    pool::members::{Queue, Record, Records},
};

enum Vacant<'a, I, A, B> {
    Free(set::Vacant<'a, Record<I, A>, B>),
    Reuse(keyed::Resident<'a, Record<I, A>, B, key::Generation>),
}

/// Each address in a nonempty proven publication has an immutable socket-address identity.
pub(super) fn try_apply<I: Eq, A, B, const N: usize, const UNIQUE: bool>(
    records: &mut Records<I, A, B>,
    incoming: &mut service::Published<I, A, N, UNIQUE>,
    prior: usize,
    preserve: bool,
    queue: &mut Queue<'_, B>,
    retired: &mut array::Vec<pool::MemberKey<B>, N>,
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
            Entry::Vacant(entry) => Vacant::Free(entry),
            Entry::Occupied(entry) => {
                if entry.get().is_desired()
                    && let Some(vacancy) = retired.vacancy()
                {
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
                            let index = vacancy
                                .as_slice()
                                .partition_point(|member| member.index() < key.index());
                            vacancy.insert(key);
                            retired[index..].rotate_right(1);
                        } else {
                            retained += 1;
                        }
                        continue;
                    }
                    vacancy.insert(entry.key());
                }
                if preserve && entry.get().health.owners != 0 {
                    continue;
                }
                match entry.try_reuse() {
                    Some(entry) => Vacant::Reuse(entry),
                    None => continue,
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
    let mut spare = spare.drain().map(Either::Right);
    let selected = keep
        .iter_mut()
        .map_while(|entry| entry.take().map(Either::Left).or_else(|| spare.next()));
    for (value, slot) in peers.drain().zip(selected) {
        match slot {
            Either::Left(mut entry) => {
                entry.get_mut().addr = value.into_parts().1;
                if let keyed::State::Ready(entry) = entry.state() {
                    entry.requeue();
                }
            }
            Either::Right(entry) => {
                let (id, addr) = value.into_parts();
                entry.insert(Record::new(id, addr), queue);
            }
        }
    }
    Ok(retained)
}

impl<I, A, B> Vacant<'_, I, A, B> {
    fn insert(self, value: Record<I, A>, queue: &mut Queue<'_, B>) {
        match self {
            Self::Free(entry) => {
                let entry = entry.insert(value);
                entry.insert();
            }
            Self::Reuse(entry) => {
                entry.replace(value, queue);
            }
        }
    }
}
