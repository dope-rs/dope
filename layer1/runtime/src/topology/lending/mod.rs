mod error;
pub mod raw;
mod root;

pub use error::Error;
pub use root::Root;
pub type Result<'report, E, T> = std::result::Result<T, Error<'report, E, T>>;
