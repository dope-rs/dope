use crate::table::token;

/// Exact host identity projections at the kernel token boundary.
pub trait Context: token::Context {
    type Key: Copy + Eq + Into<u64>;
    type Close<'d>: AsRef<u64>;
    type Retire<'d>: Retire;
    type Returned: From<u64>;

    fn read_key(raw: u64) -> Option<Self::Key>;
}

/// The encoded identity of one affine descriptor retirement.
pub trait Retire {
    fn echo(&self) -> u64;
}

pub enum Cancel<K, T> {
    Flight(K),
    Tuning(T),
}
