use std::{marker, ptr};

use crate::driver::retained::flight::storage::{Flights, Preparation, state};

/// Fully staged flight acquisition retaining its exact arena and preparation loan.
#[must_use = "prepared flight groups must be committed"]
pub struct Prepared<
    'a,
    'owner,
    T: Copy,
    const INDEX_BITS: u32 = 32,
    const GENERATION_BITS: u32 = 32,
    const GROUPS: usize = 1,
    B = (),
> {
    pub(super) arena: &'owner Flights<T, INDEX_BITS, GENERATION_BITS>,
    pub(super) preparation: marker::PhantomData<(&'a mut (), B)>,
    pub(super) states: [Preparation<'owner, T, INDEX_BITS, GENERATION_BITS>; GROUPS],
    pub(super) directory: Option<Vec<ptr::NonNull<state::Entry<T, INDEX_BITS, GENERATION_BITS>>>>,
}

impl<'owner, T: Copy, const INDEX_BITS: u32, const GENERATION_BITS: u32, const GROUPS: usize, B>
    Prepared<'_, 'owner, T, INDEX_BITS, GENERATION_BITS, GROUPS, B>
{
    /// Publishes into the arena used to prepare this batch, without allocation.
    pub fn groups(self) -> [state::Slots<'owner, T, INDEX_BITS, GENERATION_BITS>; GROUPS] {
        let Self {
            arena,
            preparation: marker::PhantomData,
            states,
            directory: next,
        } = self;
        // SAFETY: this consumed preparation owns the only outstanding plan for
        // this exact directory. No directory references escape its short reads,
        // and this leaf invokes no completion or user callbacks while mutating it.
        let dir = unsafe { &mut *arena.directory.get() };
        if let Some(next) = next {
            *dir = next;
        }
        let mut index = 0;
        states.map(|state| {
            index += 1;
            match state {
                Preparation::Reuse(slots) => slots,
                Preparation::New {
                    allocation: owned,
                    capacity,
                } if index == GROUPS => {
                    state::Group::publish::<B>(&arena.groups, dir, owned, capacity)
                }
                Preparation::New {
                    allocation: owned,
                    capacity,
                } => state::Group::publish::<()>(&arena.groups, dir, owned, capacity),
            }
        })
    }
}
