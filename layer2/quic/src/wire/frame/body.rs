use std::ops;

use crate::wire::frame::Projection;

pub(crate) fn resolve(body: &[u8], range: ops::Range<usize>) -> Result<&[u8], Projection> {
    body.get(range).ok_or(Projection)
}
