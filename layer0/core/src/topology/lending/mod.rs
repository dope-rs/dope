mod error;
pub mod raw;
mod root;

pub use error::Error;
pub use root::Root;
pub type Result<E, T, X = std::convert::Infallible> = std::result::Result<T, Error<E, T, X>>;
