use crate::{io::socket::option::tuning, memory, table::token};

/// Host completion types retained by the ring and option-storage owner.
pub trait Context {
    type Observation: Copy + Eq;
    type Token: token::Codec;
    type Layout: memory::raw::Receive;
    type Tuning: tuning::Create + tuning::raw::Quiesce;
}
