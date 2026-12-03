pub mod config;
mod error;
pub mod roots;
mod staging;
mod state;
pub mod tls;

pub use error::Error;
pub use rustls;

type Received<'d> = o3::buffer::bytes::bounded::Value<
    o3::buffer::storage::provided::raw::Slice<
        &'d mut [u8],
        o3::buffer::storage::provided::raw::Owner<'d, ()>,
    >,
>;
type Shared<'d> = o3::buffer::bytes::bounded::Value<
    o3::buffer::storage::Shared<o3::buffer::storage::provided::raw::Owner<'d, ()>>,
>;
