use std::{marker, mem};

use state::lanes;

use crate::driver::schedule::state;

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Work<'turn, 'd> {
    pub(in crate::driver::schedule) state: &'turn state::Core<'d>,
}

#[must_use = "a maintenance permit represents one admitted transition"]
pub struct Permit<'turn, 'd> {
    proof: marker::PhantomData<(&'turn mut (), crate::driver::Invariant<'d>)>,
}

impl<'turn, 'd> Work<'turn, 'd> {
    pub fn lease(
        self,
    ) -> Option<o3::mem::Lease<impl o3::mem::Return<Item = ()> + 'turn, o3::mem::lease::Open>> {
        self.state.lanes.maint.open()
    }

    pub fn remaining(self) -> usize {
        self.state.lanes.maint.remaining()
    }

    pub fn permit(self) -> Option<Permit<'turn, 'd>> {
        self.state.lanes.maint.take().ok()?;
        Some(Permit::new())
    }

    #[must_use]
    pub fn share<const N: usize>(self) -> impl Sized + 'turn {
        let ledger = &self.state.lanes.maint;
        o3::mem::raw::Shared::<lanes::Domain<'d>>::reserve_up(
            ledger,
            lanes::share::<N>(ledger.remaining(), 0),
        )
    }
}

impl<'turn, 'd> Permit<'turn, 'd> {
    fn new() -> Self {
        Self {
            proof: marker::PhantomData,
        }
    }
}

const _: () = {
    let word = mem::size_of::<usize>();
    assert!(mem::size_of::<Work<'static, 'static>>() == word);
    assert!(mem::size_of::<Permit<'static, 'static>>() == 0);
};
