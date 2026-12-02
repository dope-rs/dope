use std::num::NonZero;

use crate::conn::{Selected, machine::storage::compact};
use o3::depot::{self, arena::slab::key, index::Initialized, queue::links};

mod cores;
mod lease;
mod stores;

pub(in crate::conn) use cores::Occupied;
pub(in crate::conn) use lease::Lease;
pub(in crate::conn) use stores::Core;

const NONE: u32 = u32::MAX;

struct Free(links::Index);

pub(in crate::conn) struct Vacancy(Kind);

enum Kind {
    Recycled(Free),
    Virgin(NonZero<u32>),
}

const _: () = {
    assert!(size_of::<Free>() == size_of::<u32>());
    assert!(size_of::<Option<Free>>() == size_of::<Free>());
    assert!(size_of::<Kind>() == 2 * size_of::<u32>());
};

pub(in crate::conn) fn read<'a, T, Tag, const MAX: u32, P>(
    live: &'a Selected<&mut compact::raw::Core<T, key::Generation<MAX>>, key::Handle<Tag, MAX>, P>,
) -> &'a T {
    let index = unsafe { depot::raw::Word::from_offset(live.key().index() as usize) };
    unsafe { live.source().slot(index).value.assume_init_ref() }
}

pub(in crate::conn) fn write<'a, T, Tag, const MAX: u32, P>(
    live: &'a mut Selected<
        &mut compact::raw::Core<T, key::Generation<MAX>>,
        key::Handle<Tag, MAX>,
        P,
    >,
) -> &'a mut T {
    let (core, key) = unsafe { live.as_mut() }.into_inner();
    let index = unsafe { depot::raw::Word::from_offset(key.index() as usize) };
    unsafe { (&mut **core).slot_mut(index).value.assume_init_mut() }
}

pub(in crate::conn) fn discard<T, Tag, const MAX: u32, P>(
    live: Selected<&mut compact::raw::Core<T, key::Generation<MAX>>, key::Handle<Tag, MAX>, P>,
) {
    let (core, key) = live.into_inner();
    let index: links::Index = unsafe { depot::raw::Word::from_offset(key.index() as usize) };
    compact::raw::Core::project_mut(unsafe {
        depot::raw::Proof::<_, Initialized<P>>::new(((core, ()), index))
    })
    .0
    .discard();
}

/// # Safety
/// This exact core retains the initialized member and its operation P.
pub(in crate::conn) unsafe fn project<'a, T, Tag, const MAX: u32, P>(
    core: &'a mut compact::raw::Core<T, key::Generation<MAX>>,
    index: links::Index,
) -> Selected<&'a mut compact::raw::Core<T, key::Generation<MAX>>, key::Handle<Tag, MAX>, P> {
    let generation = unsafe { core.slot(index) }.generation;
    let key = key::Handle::from_parts(key::Parts::new(index.raw(), generation));
    unsafe { depot::raw::Proof::new((core, key)) }
}

/// # Safety
/// This exact core retains one admitted vacancy; context establishes P.
pub(in crate::conn) unsafe fn insert<'a, T, Tag, C, P, const MAX: u32>(
    core: &'a mut compact::raw::Core<T, key::Generation<MAX>>,
    context: C,
) -> Selected<&'a mut compact::raw::Core<T, key::Generation<MAX>>, key::Handle<Tag, MAX>, P>
where
    T: From<(links::Index, C)>,
{
    let index = unsafe { core.reserve() }.insert(context);
    unsafe { project(core, index) }
}
