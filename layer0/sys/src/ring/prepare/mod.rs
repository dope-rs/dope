mod feature;
pub mod inspect;

pub use feature::Feature;

/// Exact feature or registration failure during ring admission.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Rejection<C, F, R> {
    Feature(Feature),
    Cancel(C),
    Files(F),
    Range(R),
}
