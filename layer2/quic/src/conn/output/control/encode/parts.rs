use o3::{
    base::num::bounded,
    buffer::write::{self, Sink},
};
use std::convert::Infallible;

pub(in crate::conn) trait Parts {
    type Error;

    fn parts<const N: usize>(
        &mut self,
        parts: [&[u8]; N],
        room: usize,
    ) -> Result<bool, Self::Error>;
}

impl<const TAG: usize, T> Parts for write::raw::Spare<'_, TAG, T> {
    type Error = Infallible;

    fn parts<const N: usize>(
        &mut self,
        parts: [&[u8]; N],
        room: usize,
    ) -> Result<bool, Self::Error> {
        Ok(self.try_write(parts, room).is_ok())
    }
}

impl Parts for write::raw::Slice<'_> {
    type Error = Infallible;

    fn parts<const N: usize>(
        &mut self,
        parts: [&[u8]; N],
        room: usize,
    ) -> Result<bool, Self::Error> {
        let mut needed = 0usize;
        for part in parts {
            let Some(next) = needed.checked_add(part.len()) else {
                return Ok(false);
            };
            needed = next;
        }
        if needed > room {
            return Ok(false);
        }
        Ok(self.write_slices(parts).is_ok())
    }
}

impl Parts for bounded::Usize<{ usize::MAX }> {
    type Error = bounded::Error;

    fn parts<const N: usize>(
        &mut self,
        parts: [&[u8]; N],
        room: usize,
    ) -> Result<bool, Self::Error> {
        let mut end = *self;
        for part in parts {
            end = end.try_add(part.len())?;
        }
        *self = end;
        Ok(end.get() <= room)
    }
}
