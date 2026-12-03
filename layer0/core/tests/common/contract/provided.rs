use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::io::event::Dispatch;
use std::{cell, mem};

pub struct Forgotten<'a, 'd> {
    pub socket: dope_core::io::fd::handles::Descriptor<'d>,
    pub count: &'a cell::Cell<usize>,
    pub account: Option<(o3::buffer::resident::Budget<'d>, usize)>,
}

impl<'d> dope_core::executor::raw::Layout<'d> for Forgotten<'_, 'd> {
    type Scope = std::marker::PhantomData<dope_core::driver::route::KeyTag<1>>;
    type ParkPlan = ();
}

// SAFETY: this owner retains the receive descriptor and its accounting until
// the same installed application has completed native quiescence.
unsafe impl<'d> dope_core::executor::raw::App<'d> for Forgotten<'_, 'd> {
    const ROUTES: dope_core::driver::settings::Routes =
        dope_core::driver::settings::Routes::singleton::<dope_core::driver::route::KeyTag<1>>();

    fn dispatch<'event>(
        this: std::pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: dope_core::driver::schedule::Turn<'_, 'd>,
        driver: &mut dope_core::driver::life::Lifecycle<
            'd,
            impl Report<Event = crate::common::Reported>,
        >,
    ) -> std::ops::ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        use dope_core::io::transfer::Length as _;
        use o3::buffer::Residency as _;

        let member = match event.select() {
            dope_core::io::event::Selected::RecvData(member) => member,
            other => return std::ops::ControlFlow::Break(other.dispatch()),
        };
        let (done, _) = member.take();
        let (_, _, owner) = done.into_batch();
        assert_eq!(owner.as_ref(), b"retained");
        let shared: crate::common::Shared<'_> = owner.into();
        let resident = shared.resident();
        assert!(resident >= shared.len().into_raw());
        let budget = driver
            .context()
            .storage()
            .allocator()
            .try_budget(resident)
            .expect("receive budget");
        let held = shared
            .try_get(1..7, &budget)
            .expect("account selected buffer");
        let alias = held.try_clone().expect("accounted alias");
        assert_eq!(held.resident(), resident);
        assert_eq!(budget.resident(), resident);
        mem::forget(alias);
        mem::forget(held);
        mem::forget(shared);
        let this = this.get_mut();
        assert!(this.account.replace((budget, resident)).is_none());
        this.count.set(this.count.get() + 1);
        std::ops::ControlFlow::Continue(())
    }
}
