use o3::alloc;

use crate::conn::stream::state::streams::closed::half::{Kind, Number};
use crate::conn::stream::state::streams::closed::lane;
use crate::conn::stream::state::streams::closed::storage::Pool;
use crate::conn::stream::state::streams::closed::storage::sealed::index::RawIndex;
use crate::conn::stream::state::streams::closed::tree::edit::Edit;
use crate::conn::stream::state::streams::closed::tree::view;
use crate::conn::stream::state::streams::{Relative, closed};

/// Closed stream halves retained after their resident entries are released.
pub(in crate::conn) struct Set {
    storage: Pool,
    prefixes: [u64; closed::LANES],
    roots: [RawIndex; closed::LANES],
}

impl Set {
    pub(in crate::conn) fn try_new(plan: closed::Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            storage: Pool::try_new(plan)?,
            prefixes: [0; closed::LANES],
            roots: [RawIndex::NONE; closed::LANES],
        })
    }

    pub(in crate::conn) fn insert(&mut self, half: closed::Half) -> closed::Insertion {
        let number = half.number();
        match half.kind() {
            Kind::LocalBidiRecv => self.insert_lane::<lane::LocalRecv>(number),
            Kind::PeerBidiRecv => self.insert_lane::<lane::PeerBidiRecv>(number),
            Kind::PeerUniRecv => self.insert_lane::<lane::PeerUniRecv>(number),
            Kind::PeerBidiSend => self.insert_lane::<lane::PeerBidiSend>(number),
        }
    }

    pub(in crate::conn) fn is_send_done(&self, stream: Relative) -> bool {
        let Some(number) = Number::try_send(stream) else {
            return false;
        };
        self.has_lane::<lane::PeerBidiSend>(number)
    }

    pub(in crate::conn) fn contains(&self, half: closed::Half) -> bool {
        let number = half.number();
        match half.kind() {
            Kind::LocalBidiRecv => self.has_lane::<lane::LocalRecv>(number),
            Kind::PeerBidiRecv => self.has_lane::<lane::PeerBidiRecv>(number),
            Kind::PeerUniRecv => self.has_lane::<lane::PeerUniRecv>(number),
            Kind::PeerBidiSend => self.has_lane::<lane::PeerBidiSend>(number),
        }
    }

    fn insert_lane<L: lane::Lane>(&mut self, number: Number) -> closed::Insertion {
        let lane = const { L::KIND.code() as usize };
        Edit::<L>::new(
            &mut self.prefixes[lane],
            &mut self.roots[lane],
            &mut self.storage,
        )
        .insert(number)
    }

    fn has_lane<L: lane::Lane>(&self, number: Number) -> bool {
        let lane = const { L::KIND.code() as usize };
        number.get() < self.prefixes[lane]
            || view::contains(&self.storage, self.roots[lane].brand::<L>(), number)
    }
}

const _: () = assert!(std::mem::size_of::<Set>() == 7 * std::mem::size_of::<usize>());
