use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        life::finish::Finish,
        receive::credit,
        route::{KeyTag, Operation, table::conn},
        schedule::{self, ready},
    },
    executor,
};
use dope_test::alloc::Tracker;
use o3::{alloc, mem::Lease};
use std::{convert::Infallible, pin::Pin};

pub struct Owner<'a, 'd> {
    pub storage: Lease<credit::Storage<'d>>,
    pub ready: &'a ready::Slot<'d, KeyTag<0>>,
    pub target: Operation<'d, KeyTag<0>>,
}

impl<'d> Owner<'_, 'd> {
    pub fn pinned(
        schedule: schedule::Context<'d>,
        capacity: conn::Capacity,
    ) -> Result<Lease<credit::Storage<'d>>, alloc::Error> {
        let (fresh, alloc) = Tracker::measure(|| schedule.try_storage(capacity));
        assert_eq!(alloc, [1, 5 * size_of::<usize>(), 0, 0]);
        fresh
    }
}

impl<'d> executor::Observer<'d> for Owner<'_, 'd> {
    type Scope = Infallible;

    fn finished(
        this: Pin<&mut Self>,
        finish: &mut Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        use dope_core::driver::{
            receive::credit::{Arm, Take},
            schedule::ready::Readiness,
        };
        let this = this.get_mut();
        let Some(slot) = credit::Slot::iter(&this.storage).next() else {
            unreachable!("slot")
        };
        this.ready.activate();
        finish.credit().detach(&this.storage);
        assert!(matches!(slot.take(), Take::Idle));
        assert_eq!(slot.is_active(), slot.is_held());
        assert!(matches!(
            slot.arm(this.target, this.ready.target()),
            Err(Arm::Detached)
        ));
        assert!(matches!(this.ready.take(), Readiness::Ready));
        assert!(matches!(this.ready.take(), Readiness::Idle));
    }
}
