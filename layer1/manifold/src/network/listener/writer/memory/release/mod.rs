use std::ptr;

use o3::depot::arena::pool;

pub(in crate::network::listener) use claim::Claim;
pub(in crate::network::listener) use gate::Gate;
mod claim;
mod gate;

pub(in crate::network::listener) struct Lease<T> {
    pub(in crate::network::listener) entry: ptr::NonNull<pool::raw::Entry<T>>,
}
