use o3::depot::queue::resident;

use crate::driver::schedule::ready::wake::fanout::storage::{
    Entry, Key, PRESENT, Registry, Reject, Step,
};

pub(super) fn insert<W: Copy>(registry: &Registry<W>, value: W) -> Result<Key, Reject> {
    let entries = registry.entries.as_ref();
    // SAFETY: this free chain and the stable node array were initialized together.
    let view = unsafe { resident::raw::View::reserve_back(&registry.free, entries) }
        .ok_or(Reject::Full)?;
    let index = *view.key();
    // SAFETY: reserving detached the hook at this index from the same free chain.
    unsafe {
        registry
            .links
            .link_back::<0, _>(entries, index, view.hook())
    };
    view.initialize(registry.epoch.get(), value);
    Ok(Key(index))
}

pub(super) fn view<W>(registry: &Registry<W>, key: Key) -> resident::raw::View<'_, Entry<W>> {
    // SAFETY: a lease or the live cursor binds this key to the stable node array.
    unsafe { resident::raw::View::new(registry.entries.as_ref(), key.0) }
}

pub(super) fn retire<W>(registry: &Registry<W>, key: Key) {
    let view = view(registry, key);
    if registry.cursor.get() == Some(key.0) {
        registry.cursor.set(view.hook().next_index());
    }
    // SAFETY: the linear lease retains this linked hook at its original index.
    let (vacant, _) = unsafe {
        registry
            .links
            .detach_hook::<false, 0, _>(registry.entries.as_ref(), key.0, view.hook())
    };
    if registry.links.is_empty() {
        registry.draining.set(registry.epoch.get());
    }
    registry.free.recycle(vacant);
}

pub(super) fn step<W>(entry: &Entry<W>, epoch: u64) -> Step<W> {
    let state = entry.delivered.get();
    if state & !PRESENT >= epoch {
        return Step::Idle;
    }
    entry.delivered.set(epoch);
    if state & PRESENT == 0 {
        return Step::Idle;
    }
    // SAFETY: PRESENT is the payload initialization tag.
    Step::Item(unsafe { entry.value.take() })
}
