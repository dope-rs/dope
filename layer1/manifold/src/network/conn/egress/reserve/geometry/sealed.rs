use dope_net::link::egress::{self, data::position};
use o3::base::cell::region;

use crate::network::conn::egress::{
    credit, metadata, metadata::pool::store::index::Index, reserve::demand,
};

pub trait Slots: Copy {
    type Slots<'d>: 'd;

    fn last<'d>(slots: &Self::Slots<'d>) -> Index<'d>;

    fn take<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        self,
        queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        token: &mut region::Token<region::Identity<'d>>,
        charged: credit::Charged<'d>,
    ) -> Result<Self::Slots<'d>, egress::Entries>;

    fn rollback<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        slots: Self::Slots<'d>,
        queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        token: &mut region::Token<region::Identity<'d>>,
    );

    fn prefix<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        slots: Self::Slots<'d>,
        queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Index<'d>;
}
