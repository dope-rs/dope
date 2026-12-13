use crate::manifold::network::conn::identity;
use crate::net::{
    error::read,
    port::{Chunk, entry::Entry},
    read::Config,
};
use o3::{base::cell::region, depot::queue::pool::fair};
use std::ops;

pub(super) struct Row<'a, 'd, R, E, I: identity::Identity> {
    pub(super) member: fair::Member<'a, 'd, R, Entry<'d, E, I>>,
    pub(super) limit: &'a Config,
}

impl<'d, R, E, I: identity::Identity> ops::Deref for Row<'_, 'd, R, E, I> {
    type Target = Entry<'d, E, I>;

    fn deref(&self) -> &Self::Target {
        self.member.state()
    }
}

impl<'d, R, E, I: identity::Identity> Row<'_, 'd, R, E, I> {
    pub(super) fn notify(&self) {
        if let Some(wake) = self.root_wake.get() {
            wake.wake();
        } else {
            self.member.enqueue::<false>();
        }
    }

    pub(super) fn push(
        &self,
        Chunk { value, bytes }: Chunk<R>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), (R, read::Local)> {
        use fair::PushError;

        let limit = self.limit;
        let Err((value, error)) = self.member.try_push(
            token,
            value,
            bytes.into_nonzero(),
            limit.chunks,
            limit.bytes,
        ) else {
            return Ok(());
        };
        let cause = match error {
            PushError::Count(actual) => read::Local::ChunkCountTooLarge {
                actual: read::Chunks::new(actual),
                maximum: read::Chunks::new(limit.chunks.get() as usize),
            },
            PushError::Weight(actual) => read::Local::BufferedBytesTooLarge {
                actual: read::Buffer::new(actual),
                maximum: read::Buffer::new(u64::from(limit.bytes.get())),
            },
            PushError::Full => read::Local::RetentionExhausted,
        };
        Err((value, cause))
    }
}
