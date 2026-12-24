//! files, devices and streams of bytes, without blocking the worker

mod bytes;
mod copying;
mod device;
mod fault;
mod files;
mod given;
mod jobs;
mod pieces;
pub mod pipe;
mod whole;
pub mod wires;

pub use bytes::Bytes;
pub use copying::Copying;
pub use device::Device;
pub use fault::Fault;
pub use files::Files;
pub use given::Given;
pub use jobs::Jobs;
pub use pieces::Pieces;
pub use whole::Whole;

/// the sizes that a server uses: `Files<JOBS, PAGE>`
pub const JOBS: usize = 8;
pub const PAGE: usize = 64 << 10;
