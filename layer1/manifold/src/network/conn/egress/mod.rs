use dope_net::link::egress::data;

pub mod credit;
pub mod exec;
pub mod metadata;
pub mod pair;
pub mod reserve;
pub(crate) mod flight;
mod nonempty;
mod storage;

pub use nonempty::NonEmpty;
pub(crate) use storage::Storage;

pub type Queue<'a, 'd, B = o3::buffer::storage::Shared> = metadata::Queue<
    'a, 'd, B, (), credit::Ready<'d>,
    reserve::demand::Fallible, <B as data::raw::Payload<'d>>::Position,
>;

/// Exact drain state of one connection's admitted egress.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Pending {
    Absent,
    Present,
}

const _: () = {
    assert!(std::mem::size_of::<Pending>() == std::mem::size_of::<bool>());
    assert!(std::mem::align_of::<Pending>() == std::mem::align_of::<bool>());
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cleared {
    /// The lane is empty and may be reused.
    Done,
    /// Retained entries remain, but this turn admitted no more cleanup work.
    Retry,
    /// A kernel flight still retains the lane.
    Waiting,
}

mod sealed {
    pub trait Weight {}
    impl Weight for usize {}
    impl Weight for () {}
}

/// Immutable wire lengths or no weight accounting.
pub trait Weight: sealed::Weight + Copy + Default {
    fn of(geometry: dope_net::link::egress::Geometry) -> Self;
    fn add(self, other: Self) -> Self;
    fn wrapping_sub(self, other: Self) -> Self;
}

impl Weight for usize {
    #[inline]
    fn of(geometry: dope_net::link::egress::Geometry) -> Self {
        geometry.wire().into_nonzero().get() as usize
    }

    #[inline]
    fn add(self, other: Self) -> Self { self.wrapping_add(other) }

    #[inline]
    fn wrapping_sub(self, other: Self) -> Self { self.wrapping_sub(other) }
}

impl Weight for () {
    #[inline]
    fn of(_: dope_net::link::egress::Geometry) -> Self {}
    #[inline]
    fn add(self, _: Self) -> Self {}
    #[inline]
    fn wrapping_sub(self, _: Self) -> Self {}
}

