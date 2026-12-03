use dope_net::link::egress::{self, data::position};
use o3::base::cell::region;

use crate::network::conn::egress::{
    credit, metadata,
    metadata::pool::store::index::Index,
    reserve::demand,
};

pub trait Slots: Copy {
    type Slots<'d>: 'd;

    fn last<'d>(slots: &Self::Slots<'d>) -> Index<'d>;

    /// # Safety
    /// Credit for these slots was charged once to this exact queue.
    /// This call consumes that admission; on Err the caller must refund it.
    unsafe fn take<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        self,
        queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Result<Self::Slots<'d>, egress::Entries>;

    /// # Safety
    /// These unpublished slots and credit are this queue's original reservation.
    /// Consume once; destroy initialized values before allowing their slots to be reused.
    unsafe fn rollback<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        slots: Self::Slots<'d>,
        queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        token: &mut region::Token<region::Identity<'d>>,
    );

    /// # Safety
    /// This is this queue's original reservation; its second payload is absent.
    /// Consume once; the returned first slot remains reserved to the caller.
    unsafe fn prefix<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        slots: Self::Slots<'d>,
        queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Index<'d>;
}
