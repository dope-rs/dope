use o3::buffer::write::consume;
use o3::buffer;

use crate::{app::receive::Failure, client::session::codec::staging};

pub fn more<R, const MAX: u32>(
    input: buffer::raw::Input<&mut R, consume::scope::Prefix<MAX>>,
    limit: staging::Limit,
) -> Result<(), Failure>
where
    R: buffer::raw::Consume,
{
    let left = input.left();
    match limit.0 {
        staging::Bound::Buffered(limit) if left >= limit.get() as usize => {
            return Err(Failure::ParseCapacity);
        }
        staging::Bound::Direct if left != 0 => return Err(Failure::ParseCapacity),
        staging::Bound::Buffered(_) | staging::Bound::Direct => {}
    }
    input.commit();
    Ok(())
}
