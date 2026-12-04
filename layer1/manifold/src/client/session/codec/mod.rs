use std::{
    mem::{self, MaybeUninit},
    num::{self, NonZero},
};

use dope_core::io::transfer;

pub use bytes::Bytes;
use o3::buffer::{
    self, hold,
    resident::{self, staging::Buf},
    storage::{Owned, Shared},
    write::{
        Sink as _,
        consume::{Consume as _, scope},
    },
};
use staging::Buffer;

use crate::app::receive::Failure;

mod bytes;
pub mod staging;
pub mod storage;

pub trait Codec {
    type Staging: staging::Policy;
    type State<'d>;
    type Storage<S>;

    fn staging(&self) -> <Self::Staging as staging::Policy>::Spec;

    fn input<'d, S>(
        &self,
        source: S,
        budget: resident::Budget<'d>,
    ) -> (Self::Storage<S>, Self::State<'d>);

    fn source<S: buffer::raw::Source>(storage: &Self::Storage<S>) -> &S;

    fn edit<S>(storage: &mut Self::Storage<S>) -> storage::Edit<'_, S>;

    fn restart<'a, 'd, S>(
        &self,
        storage: &'a mut Self::Storage<S>,
        _: &Self::State<'d>,
    ) -> storage::Edit<'a, S> {
        Self::edit(storage)
    }
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Exact(num::NonZero<u32>);

impl Exact {
    pub(in crate::client::session) const fn from_valid(target: usize) -> Self {
        Self(num::NonZero::<u32>::MIN.saturating_add(target as u32 - 1))
    }

    pub(in crate::client::session) const fn count(self) -> num::NonZero<u32> {
        self.0
    }
}

pub struct Source<'d, B: Buffer<'d>, C> {
    pub(in crate::client) stage: B,
    pub(in crate::client) received: Received<'d, B::Staged, C>,
}

pub(in crate::client) enum Received<'d, P, C> {
    /// An empty source has no nonzero prefix to consume.
    Vacant(&'d [u8; 0]),
    Staged {
        proof: P,
        pending: Option<C>,
        target: Option<Exact>,
    },
    Chunk {
        chunk: C,
        active: bool,
    },
}

impl<'d, B: Buffer<'d>, C: buffer::raw::Consume> Source<'d, B, C> {
    pub(in crate::client) fn new(stage: B) -> Self {
        Self {
            stage,
            received: Received::Vacant(&[]),
        }
    }

    /// Releases a fully consumed direct owner while preserving the empty stage.
    pub(in crate::client::session) fn direct(&mut self) {
        if let Received::Chunk { chunk, .. } = &self.received
            && chunk.as_ref().is_empty()
        {
            self.received = Received::Vacant(&[]);
        }
    }

    pub(in crate::client::session) fn prepare(&mut self) -> Result<bool, Failure> {
        match &mut self.received {
            Received::Chunk { active, .. } => *active = true,
            Received::Staged {
                proof,
                pending,
                target,
            } => {
                let stage = self.stage.staged_mut(proof);
                if stage.as_ref().is_empty()
                    && let Some(chunk) = pending.take()
                {
                    self.received = Received::Chunk {
                        chunk,
                        active: true,
                    };
                } else if let Some(chunk) = pending {
                    let limit = match target {
                        Some(target) => target.count().get() as usize,
                        None => usize::MAX,
                    };
                    while let Some(count) = NonZero::new(
                        stage
                            .spare()
                            .min(limit - stage.remaining())
                            .min(chunk.as_ref().len()),
                    ) {
                        let input = buffer::raw::Input::from(&mut *chunk)
                            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                            .map_err(Failure::Input)?;
                        stage
                            .write_slice(input.view().as_slice())
                            .map_err(Failure::Staging)?;
                        input.commit();
                    }
                    if chunk.as_ref().is_empty() {
                        *pending = None;
                    }
                }
            }
            Received::Vacant(_) => {}
        }
        self.direct();
        Ok(!self.as_ref().is_empty())
    }

    pub(in crate::client::session) fn preserve(
        &mut self,
        target: Option<Exact>,
    ) -> Result<bool, Failure> {
        let len = self.as_ref().len();
        if len != 0 || target.is_some() {
            let proof = self
                .stage
                .try_reserve(target.map(|exact| {
                    NonZero::<usize>::MIN.saturating_add(exact.count().get() as usize - 1)
                }))
                .map_err(Failure::Staging)?;
            let result = if let Received::Chunk { chunk, .. } = &mut self.received {
                let stage = self.stage.staged_mut(&proof);
                stage
                    .write_slice(chunk.as_ref())
                    .map_err(Failure::Staging)?;
                match NonZero::new(len) {
                    None => Ok(()),
                    Some(count) => {
                        match buffer::raw::Input::from(&mut *chunk)
                            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                        {
                            Ok(input) => {
                                input.commit();
                                Ok(())
                            }
                            Err(error) => Err(Failure::Input(error)),
                        }
                    }
                }
            } else {
                Ok(())
            };
            self.received = Received::Staged {
                proof,
                pending: match mem::replace(&mut self.received, Received::Vacant(&[])) {
                    Received::Chunk { chunk, .. } => (!chunk.as_ref().is_empty()).then_some(chunk),
                    Received::Staged { pending, .. } => pending,
                    Received::Vacant(_) => None,
                },
                target,
            };
            result?;
        }
        Ok(matches!(
            &self.received,
            Received::Staged {
                pending: Some(_),
                ..
            }
        ))
    }
}

impl<'d, B: Buffer<'d>, C: AsRef<[u8]>> AsRef<[u8]> for Source<'d, B, C> {
    fn as_ref(&self) -> &[u8] {
        match &self.received {
            Received::Vacant(bytes) => *bytes,
            Received::Staged { proof, .. } => self.stage.staged(proof).as_ref(),
            Received::Chunk { chunk, .. } => chunk.as_ref(),
        }
    }
}

const _: () = {
    use std::mem::size_of;

    use crate::network::wire;
    use crate::network::wire::receive::Chunk;

    use crate::client::session::codec::staging::Empty;

    type Direct<'d> = Source<'d, Empty<'d>, Chunk<'d, 'd, wire::Identity>>;
    type Buffered<'d> = Source<'d, Buf<'d>, Chunk<'d, 'd, wire::Identity>>;
    assert!(size_of::<Direct<'_>>() == 4 * size_of::<usize>());
    assert!(size_of::<Buffered<'_>>() == 9 * size_of::<usize>());
    assert!(size_of::<buffer::View<'_, Direct<'_>>>() == 3 * size_of::<usize>());
    assert!(size_of::<buffer::View<'_, Buffered<'_>>>() == 3 * size_of::<usize>());
};

// SAFETY: each selected view exposes only this branch's unchanged backing.
unsafe impl<'d, B: Buffer<'d>, C: hold::raw::Retain<'d>> hold::raw::Retain<'d>
    for Source<'d, B, C>
{
    fn try_copy<T: From<Owned<resident::Budget<'d>>>>(
        view: buffer::View<'_, Self>,
        budget: &resident::Budget<'d>,
        place: &mut MaybeUninit<T>,
    ) -> Result<(), hold::Error> {
        let source = view.source();
        match &source.received {
            Received::Vacant(_) => {
                place.write(T::from(Owned::default()));
                Ok(())
            }
            Received::Staged { proof, .. } => {
                // SAFETY: the admitted range belongs to this staged source.
                let view = unsafe {
                    <Buf<'d> as hold::raw::Retain<'d>>::project(view, source.stage.staged(proof))
                };
                <Buf<'d> as hold::raw::Retain<'d>>::try_copy(view, budget, place)
            }
            Received::Chunk { chunk, .. } => {
                // SAFETY: the admitted range belongs to this direct source.
                C::try_copy(unsafe { C::project(view, chunk) }, budget, place)
            }
        }
    }

    fn try_retain<T: From<Shared<hold::Owner<'d>>> + From<Owned<resident::Budget<'d>>>>(
        view: buffer::View<'_, Self>,
        budget: &resident::Budget<'d>,
        place: &mut MaybeUninit<T>,
    ) -> Result<(), hold::Error> {
        let source = view.source();
        match &source.received {
            Received::Vacant(_) => {
                place.write(T::from(Shared::<hold::Owner<'_>>::EMPTY));
                Ok(())
            }
            Received::Staged { proof, .. } => {
                // SAFETY: the admitted range belongs to this staged source.
                let view = unsafe {
                    <Buf<'d> as hold::raw::Retain<'d>>::project(view, source.stage.staged(proof))
                };
                <Buf<'d> as hold::raw::Retain<'d>>::try_retain(view, budget, place)
            }
            Received::Chunk { chunk, .. } => {
                // SAFETY: the admitted range belongs to this direct source.
                C::try_retain(unsafe { C::project(view, chunk) }, budget, place)
            }
        }
    }

    fn try_share<T: From<Shared<hold::Owner<'d>>>>(
        view: buffer::View<'_, Self>,
        budget: &resident::Budget<'d>,
        limit: usize,
        place: &mut MaybeUninit<T>,
    ) -> Result<bool, hold::Error> {
        let source = view.source();
        match &source.received {
            Received::Vacant(_) => Ok(false),
            Received::Staged { proof, .. } => {
                // SAFETY: the admitted range belongs to this staged source.
                let view = unsafe {
                    <Buf<'d> as hold::raw::Retain<'d>>::project(view, source.stage.staged(proof))
                };
                <Buf<'d> as hold::raw::Retain<'d>>::try_share(view, budget, limit, place)
            }
            Received::Chunk { chunk, .. } => {
                // SAFETY: the admitted range belongs to this direct source.
                C::try_share(unsafe { C::project(view, chunk) }, budget, limit, place)
            }
        }
    }
}

impl<'d, B: Buffer<'d>, C: buffer::Residency> buffer::Residency for Source<'d, B, C> {
    fn resident(&self) -> usize {
        match &self.received {
            Received::Vacant(_) => 0,
            Received::Staged { proof, .. } => self.stage.staged(proof).resident(),
            Received::Chunk { chunk, .. } => chunk.resident(),
        }
    }
}

// SAFETY: every view and consumption selects the same exclusively owned source.
unsafe impl<'d, B: Buffer<'d>, C: buffer::raw::Consume> buffer::raw::Consume for Source<'d, B, C> {
    fn consume<const MAX: u32>(prefix: buffer::raw::Input<&mut Self, scope::Prefix<MAX>>) {
        let (source, end) = prefix.into_parts();
        match &mut source.received {
            Received::Vacant(_) => {}
            Received::Staged { proof, target, .. } => {
                // SAFETY: the staged variant exposes exactly the unchanged stage range.
                Buf::consume(unsafe {
                    buffer::raw::Input::from_parts(source.stage.staged_mut(proof), end)
                });
                *target = None;
            }
            Received::Chunk { chunk, .. } => {
                // SAFETY: the direct variant exposes exactly this unchanged chunk range.
                C::consume(unsafe { buffer::raw::Input::from_parts(chunk, end) });
            }
        }
    }
}
