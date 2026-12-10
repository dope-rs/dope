use crate::reply::recv;
use o3::depot::arena::linked;
use o3::depot::arena::linked::fifo::ends;

pub(in crate::reply) mod raw;

pub(in crate::reply) struct Owner<const KINDS: usize = 1> {
    pub(in crate::reply) data: ends::Exclusive<linked::raw::Index>,
    pub(in crate::reply) acceptance: [Option<recv::Accepted>; KINDS],
    pub(in crate::reply) sum: raw::Sum,
}
