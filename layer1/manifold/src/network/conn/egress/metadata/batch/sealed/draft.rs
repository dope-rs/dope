use dope_core::io::transfer;
use dope_net::link::egress::{self, Admission, Credit, Entries, Rejection, Resident, lane::Lane};
use o3::{
    base::cell::region,
    depot::{arena::linked::row, queue::pool::fair::credit::Shortage},
};

use crate::network::conn::egress::{
    NonEmpty, credit,
    metadata::{self, batch},
    reserve::demand,
};

pub struct Draft<'queue, 'token, 'd, T, M: credit::Access<'d>>(
    row::Draft<'queue, 'token, 'd, T, M::Tag<()>, transfer::NonZero, M::Book, demand::Fallible>,
);

impl<'queue, 'token, 'd, T, M: credit::Access<'d>> Draft<'queue, 'token, 'd, T, M> {
    pub fn try_new(
        queue: metadata::Queue<'queue, 'd, T, (), M>,
        token: &'token mut region::Token<region::Identity<'d>>,
        plan: batch::Plan,
    ) -> Result<Self, Admission> {
        let amount = plan.amount();
        match queue.row.try_draft(token, amount) {
            Ok(draft) => Ok(Self(draft)),
            Err(cause) => Err(credit::error(queue.lane(), amount, cause)),
        }
    }

    pub fn try_push(&mut self, load: NonEmpty<T>) -> Result<(), batch::Rejected<T>> {
        let geometry = load.geometry();
        let shortage = match self.0.try_entry(geometry.resident().raw()) {
            Ok(spot) => {
                spot.insert(load.into_inner(), M::tag(()), geometry.wire());
                return Ok(());
            }
            Err(cause) => cause,
        };
        let charge = load.charge();
        let cause = match shortage {
            Shortage::Entries => egress::Shortage::Entries {
                available: Entries::new(0),
                requested: Entries::new(1),
            },
            Shortage::Resident {
                requested: need,
                available: have,
            } => egress::Shortage::Resident {
                available: Resident::new(have),
                requested: Resident::new(need),
            },
            Shortage::Storage { available: free } => {
                let cause = Admission::Storage {
                    lane: Lane::at(self.0.index()),
                    requested: Credit::new(Entries::new(1), geometry.resident()),
                    available: Entries::new(free),
                };
                let reason = Rejection::Capacity { charge, cause };
                return Err(batch::Rejected { load, reason });
            }
        };
        let reason = Rejection::BatchCapacity {
            requested: charge,
            remaining: credit::balance(self.0.remaining()),
            cause,
        };
        Err(batch::Rejected { load, reason })
    }

    pub fn publish(self) -> Result<(), Credit> {
        self.0.publish().map_err(credit::balance)
    }
}
