//! files, without blocking the worker

mod bytes;
mod copying;
mod fault;
mod files;
mod given;
mod jobs;
mod pieces;

pub use bytes::Bytes;
pub use copying::Copying;
pub use fault::Fault;
pub use files::Files;
pub use given::Given;
pub use jobs::Jobs;
pub use pieces::Pieces;

/// the sizes that a server uses: `Files<JOBS, PAGE>`
pub const JOBS: usize = 8;
pub const PAGE: usize = 64 << 10;
