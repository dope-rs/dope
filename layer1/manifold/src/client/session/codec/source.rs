use std::{mem, num::NonZero};

use dope_core::io::transfer;
use o3::buffer::{
    self, hold,
    write::{Sink as _, consume::Consume as _},
};

use crate::{
    app::receive::Failure,
    client::session::codec::{Exact, staging::Buffer},
};

pub(in crate::client::session) trait Source {
    fn direct(&mut self);
    fn prepare(&mut self) -> Result<bool, Failure>;
    fn preserve(&mut self, target: Option<Exact>) -> Result<bool, Failure>;
}

impl<'d, B: Buffer<'d>, C: buffer::raw::Consume> Source for hold::raw::Duplex<'d, B, C, Exact> {
    /// Releases a fully consumed direct owner while preserving the empty stage.
    fn direct(&mut self) {
        if let hold::raw::Choice::Chunk { chunk, .. } = &self.choice
            && chunk.as_ref().is_empty()
        {
            self.choice = hold::raw::Choice::Vacant(&[]);
        }
    }

    fn prepare(&mut self) -> Result<bool, Failure> {
        self.direct();
        match &mut self.choice {
            hold::raw::Choice::Vacant(_) => Ok(false),
            hold::raw::Choice::Chunk { active, .. } => {
                *active = true;
                Ok(true)
            }
            hold::raw::Choice::Staged {
                proof,
                pending,
                target,
            } => {
                let stage = self.stage.staged_mut(proof);
                let end = target.map(|exact| exact.count().get() as usize);
                let required = end.unwrap_or(1);
                let mut len = stage.remaining();
                if len == 0
                    && let Some(chunk) = pending.take_if(|chunk| chunk.as_ref().len() >= required)
                {
                    self.choice = hold::raw::Choice::Chunk {
                        chunk,
                        active: true,
                    };
                    return Ok(true);
                }
                while let Some(chunk) = pending {
                    let bytes = chunk.as_ref().len();
                    if bytes == 0 {
                        *pending = None;
                        break;
                    }
                    let room = end.map_or_else(|| stage.spare(), |end| end - len);
                    let Some(count) = NonZero::new(room.min(bytes)) else {
                        break;
                    };
                    let input = buffer::raw::Input::from(&mut *chunk)
                        .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                        .map_err(Failure::Input)?;
                    stage
                        .write_slice(input.view().as_slice())
                        .map_err(Failure::Staging)?;
                    input.commit();
                    len += count.get();
                    if count.get() == bytes {
                        *pending = None;
                        break;
                    }
                }
                Ok(len >= required)
            }
        }
    }

    fn preserve(&mut self, target: Option<Exact>) -> Result<bool, Failure> {
        let len = self.as_ref().len();
        if len != 0 || target.is_some() {
            let proof = self
                .stage
                .try_reserve(target.map(|exact| {
                    NonZero::<usize>::MIN.saturating_add(exact.count().get() as usize - 1)
                }))
                .map_err(Failure::Staging)?;
            let mut result = Ok(());
            if let hold::raw::Choice::Chunk { chunk, .. } = &mut self.choice {
                let stage = self.stage.staged_mut(&proof);
                stage
                    .write_slice(chunk.as_ref())
                    .map_err(Failure::Staging)?;
                if let Some(count) = NonZero::new(len) {
                    match buffer::raw::Input::from(&mut *chunk)
                        .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                    {
                        Ok(input) => {
                            input.commit();
                        }
                        Err(error) => result = Err(Failure::Input(error)),
                    }
                }
            }
            self.choice = hold::raw::Choice::Staged {
                proof,
                pending: match mem::replace(&mut self.choice, hold::raw::Choice::Vacant(&[])) {
                    hold::raw::Choice::Chunk { chunk, .. } => result.is_err().then_some(chunk),
                    hold::raw::Choice::Staged { pending, .. } => pending,
                    hold::raw::Choice::Vacant(_) => None,
                },
                target,
            };
            result?;
        }
        Ok(matches!(
            &self.choice,
            hold::raw::Choice::Staged {
                pending: Some(_),
                ..
            }
        ))
    }
}
