use dope::limit;
use dope_sys::ring;
use o3::proof;

/// a test's storage for its ring, and the bed made of it
pub trait Stock: Sized {
    type Bed<'d>: proof::Primal
    where
        Self: 'd;

    /// what strangers may fill; as good as no bound
    fn purse(&self) -> limit::Purse {
        use crate::HOUSE;
        use std::num::NonZeroU32;
        limit::Purse {
            house: HOUSE,
            line: NonZeroU32::MAX,
            tails: u32::MAX,
            windows: 256,
            pool: 1 << 40,
            workers: NonZeroU32::MIN,
        }
    }

    /// runs `test` on a ring over this storage; `play::Engine` needs its `play::Net` first
    #[track_caller]
    fn open<K: ring::raw::Kernel, T>(
        self,
        plan: &ring::Plan,
        test: impl FnOnce(crate::Site<'_, '_, Self, K>) -> T,
    ) -> T {
        use crate::site::Run;
        use dope::{queue::Ring, random::Seed, wake::Bell};
        use dope_manifold::conn::Purse;
        let purse = Purse::new(self.purse(), &Seed::from_bytes([7; 16]));
        let mut store = (self, Bell::new().expect("bell"), purse);
        let run = Run::new(test);
        Ring::<K>::mount(plan, &mut store, run).expect("mount")
    }
}

impl Stock for () {
    type Bed<'d> = ();
}
