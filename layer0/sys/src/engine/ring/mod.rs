pub mod config;
mod context;

pub use context::Context;

use crate::{
    io::socket::option::tuning,
    table::token::{self, host},
};

pub trait Source<C: host::Context, L, const OPTIONS: usize> {
    type Token: token::Codec<Context = C>;
    type Tuning: tuning::Create + tuning::raw::Quiesce;
    const LAYOUT: ();
}
