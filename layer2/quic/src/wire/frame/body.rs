use std::ops;

use crate::wire::frame::Projection;

#[inline]
pub(crate) fn locate(body: &[u8], bytes: &[u8]) -> ops::Range<usize> {
    body.subslice_range(bytes)
        .map_or(usize::MAX..usize::MAX, Into::into)
}

pub(crate) fn resolve(body: &[u8], range: ops::Range<usize>) -> Result<&[u8], Projection> {
    body.get(range).ok_or(Projection)
}

pub(crate) fn part<'wire>(
    body: &'wire [u8],
    outer: &ops::Range<usize>,
    inner: ops::Range<usize>,
) -> Result<&'wire [u8], Projection> {
    resolve(body, outer.clone())?.get(inner).ok_or(Projection)
}
