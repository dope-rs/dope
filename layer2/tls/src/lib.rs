use o3::buffer::{
    bytes::bounded,
    pool::{self, owners},
    storage::{self, provided},
};

pub mod config;
mod error;
pub mod roots;
mod staging;
mod state;
pub mod tls;

pub use error::Error;
pub use rustls;

type Received<'d> = bounded::Value<
    provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, provided::raw::Open, ()>>,
>;
type Shared<'d, A = provided::raw::Open> =
    bounded::Value<storage::Shared<provided::raw::Owner<'d, A, ()>>>;
type Pooled<'d> = storage::Shared<Option<owners::Edge<owners::Plain, pool::Borrowed<'d>>>>;
