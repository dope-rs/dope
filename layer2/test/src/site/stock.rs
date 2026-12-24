use dope_sys::ring;
use o3::proof;

/// a test's storage for its ring, and the bed made of it
pub trait Stock: Sized {
    type Bed<'d>: proof::Primal
    where
        Self: 'd;

    /// runs `test` on a ring over this storage; `play::Engine` needs its `play::Net` first
    #[track_caller]
    fn open<K: ring::raw::Kernel, T>(
        self,
        plan: &ring::Plan,
        test: impl FnOnce(crate::Site<'_, '_, Self, K>) -> T,
    ) -> T {
        use crate::site::Run;
        use dope::{queue::Ring, wake::Bell};
        let mut store = (self, Bell::new().expect("bell"));
        let run = Run::new(test);
        Ring::<K>::mount(plan, &mut store, run).expect("mount")
    }
}

impl Stock for () {
    type Bed<'d> = ();
}
