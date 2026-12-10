use std::ops;

use crate::wire::frame::Projection;

pub(crate) fn locate(body: &[u8], bytes: &[u8]) -> ops::Range<usize> {
    body.subslice_range(bytes)
        .map_or(usize::MAX..usize::MAX, Into::into)
}

pub(crate) fn resolve(body: &[u8], range: ops::Range<usize>) -> Result<&[u8], Projection> {
    body.get(range).ok_or(Projection)
}
