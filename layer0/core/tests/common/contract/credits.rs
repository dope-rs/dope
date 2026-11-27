use std::cell::Cell;

pub struct Context<'a>(pub &'a Cell<usize>);

impl Drop for Context<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

pub struct Owner<'a, 'd> {
    pub storage: dope_core::driver::receive::credit::Storage<'d>,
    pub ready:
        &'a dope_core::driver::schedule::ready::Slot<'d, dope_core::driver::route::KeyTag<0>>,
    pub target: dope_core::driver::route::Operation<'d, dope_core::driver::route::KeyTag<0>>,
}

impl<'d> dope_core::executor::raw::Layout<'d> for Owner<'_, 'd> {
    type Scope = std::convert::Infallible;
    type ParkPlan = ();
}

// SAFETY: this owner retains the exact storage until native quiescence and
// detaches its credit once before dropping it. It submits no native operation.
unsafe impl<'d> dope_core::executor::raw::App<'d> for Owner<'_, 'd> {
    const ROUTES: dope_core::driver::settings::Routes = dope_core::driver::settings::Routes::EMPTY;

    fn finish(
        this: std::pin::Pin<&mut Self>,
        _: dope_core::driver::life::Install<'_, 'd>,
        finish: &mut dope_core::driver::life::finish::Finish<'_, 'd, impl dope_core::io::Report>,
    ) {
        use dope_core::driver::{
            receive::credit::{Take, error::Arm},
            route::indices::SlotIndex,
            schedule::ready::Readiness,
        };
        let this = this.get_mut();
        let slot = this.storage.get(SlotIndex::ZERO).expect("credit slot");
        this.ready.activate();
        finish.credit().detach(&this.storage);
        assert!(matches!(slot.take(), Take::Idle));
        assert!(!slot.is_active());
        assert!(matches!(
            slot.control().arm(this.target, this.ready.target()),
            Err(Arm::Detached)
        ));
        assert!(matches!(this.ready.take(), Readiness::Ready));
        assert!(matches!(this.ready.take(), Readiness::Idle));
    }
}
