use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        life::finish::Finish,
        receive::credit,
        route::{KeyTag, Operation},
        schedule::ready,
    },
    executor,
};
use o3::mem::Lease;
use std::{cell::Cell, convert::Infallible, pin::Pin};

pub struct Context<'a>(pub &'a Cell<usize>);

impl Drop for Context<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

pub struct Owner<'a, 'd> {
    pub storage: Lease<credit::Storage<'d>>,
    pub ready: &'a ready::Slot<'d, KeyTag<0>>,
    pub target: Operation<'d, KeyTag<0>>,
}

impl<'d> executor::Observer<'d> for Owner<'_, 'd> {
    type Scope = Infallible;

    fn finished(
        this: Pin<&mut Self>,
        finish: &mut Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        use dope_core::driver::{
            receive::credit::{Take, error::Arm},
            route::indices::SlotIndex,
            schedule::ready::Readiness,
        };
        let this = this.get_mut();
        let slot = credit::Slot::get(&this.storage, SlotIndex::ZERO);
        assert!(slot.is_ok(), "credit slot: {:?}", slot.as_ref().err());
        this.ready.activate();
        finish.credit().detach(&this.storage);
        if let Ok(slot) = slot {
            assert!(matches!(slot.take(), Take::Idle));
            assert!(!slot.is_active());
            assert!(matches!(
                slot.control().arm(this.target, this.ready.target()),
                Err(Arm::Detached)
            ));
        }
        assert!(matches!(this.ready.take(), Readiness::Ready));
        assert!(matches!(this.ready.take(), Readiness::Idle));
    }
}
