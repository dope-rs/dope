use crate::{engine::admit::Issued, ring::cqe::flags::Buffer};

pub mod canary;

/// Returns a receive slot to its original native storage owner.
pub trait Release {
    fn release(issued: Issued<&mut Self, (), Buffer>);
}
