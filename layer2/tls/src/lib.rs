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

type Received<'d> =
    bounded::Value<provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, ()>>>;
type Shared<'d> = bounded::Value<storage::Shared<provided::raw::Owner<'d, ()>>>;
type Pooled<'d> = storage::Shared<Option<owners::Edge<owners::Plain, pool::Borrowed<'d>>>>;
