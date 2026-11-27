use std::{cell, mem};

use dope_core::driver::{life, storage};
use o3::{
    buffer::storage::{
        provided,
        provided::{account, view},
    },
    mem::rc,
};

pub struct Item<'a> {
    bytes: [u8; 4],
    drops: &'a cell::Cell<usize>,
}

impl Drop for Item<'_> {
    fn drop(&mut self) {
        self.drops.set(self.drops.get() + 1);
    }
}

pub struct Joined<'s>(pub &'s cell::Cell<usize>);

type Arenas<'s> = (provided::Arena<Item<'s>>, provided::Arena<Item<'s>>);

impl<'s, Report: dope_core::io::Report> life::Operation<storage::Scope<Arenas<'s>>, (), Report>
    for Joined<'s>
{
    type Output = Result<(usize, usize), Error>;

    fn run<'a, 'p, 'd>(
        self,
        mut scope: life::Scope<'a, 'd, Report>,
        storage: storage::Loan<'a, 'p, 'd, storage::Scope<Arenas<'s>>>,
        _: &'a (),
    ) -> Self::Output
    where
        'd: 'p,
        'p: 'a,
        'd: 'a,
        Self: 'd,
        storage::Scope<Arenas<'s>>: 'd,
    {
        let (first, second) = *storage.pinned().get_ref();
        let context = scope.context();
        let budget = context
            .storage()
            .allocator()
            .try_budget(8)
            .map_err(Error::Budget)?;
        for root in [first, second] {
            let vacant = root.vacant().ok_or(Error::Full)?;
            let owner = vacant.try_insert(
                Item {
                    bytes: *b"held",
                    drops: self.0,
                },
                4,
                |item| &mut item.bytes,
            );
            let owner = owner.map_err(|error| Error::Projection(error.discard()))?;
            let held = owner
                .try_account(&budget)
                .map_err(|error| Error::Account(error.discard()))?;
            let alias = held.try_clone().map_err(Error::Clone)?;
            mem::forget(held);
            mem::forget(alias);
        }
        Ok((budget.resident(), self.0.get()))
    }
}

#[derive(Debug)]
pub enum Error {
    Budget(storage::Exhausted),
    Full,
    Projection(view::LengthError),
    Account(account::Cause),
    Clone(rc::Error),
}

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
        event: dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: dope_core::driver::schedule::Turn<'_, 'd>,
        driver: &mut dope_core::driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> std::ops::ControlFlow<dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        use dope_core::io::transfer::Length as _;
        use o3::buffer::Residency as _;

        let member = match event.select() {
            dope_core::io::event::Selected::RecvData(member) => member,
            other => return std::ops::ControlFlow::Break(other.into_dispatch()),
        };
        let (done, _) = member.take();
        let (_, _, owner) = done.into_parts();
        assert_eq!(owner.as_slice(), b"retained");
        let shared = owner.into_shared();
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
