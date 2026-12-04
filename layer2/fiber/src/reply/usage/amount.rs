use crate::reply::usage::Usage;
pub trait Amount: Copy + Eq {
    const AXIS: usize;

    fn usage(self) -> Usage;
}
