mod error;
pub mod raw;
mod root;

pub use error::Error;
pub use root::Root;
pub type Result<'report, E, T, X = std::convert::Infallible> =
    std::result::Result<T, Error<'report, E, T, X>>;
