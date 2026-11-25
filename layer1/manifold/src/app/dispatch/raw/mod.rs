use std::{marker, mem, ops, pin};

use dope_core::{
    driver::{
        self,
        result::SubmitError,
        retained::flight,
        route::{self, kind},
        schedule,
    },
    io::fs,
};
use dope_runtime::executor;

use crate::{
    app::{dispatch::event, env},
    network::listener,
};

mod activate;
mod omit;
mod resume;
mod wakes;

pub use activate::Activate;
pub use omit::Omit;
pub use resume::Resume;
pub use wakes::Wakes;

/// Ordinary driver access.
pub struct Plain;

/// Driver access for retained submissions.
pub struct Retained;

/// A statically narrowed driver context.
///
/// Plain contexts do not expose `submit_file`.
#[repr(transparent)]
pub struct Context<'a, 'd, A> {
    inner: driver::Context<'a, 'd>,
    access: marker::PhantomData<A>,
}

impl<'a, 'd> Context<'a, 'd, Retained> {
    pub fn new(inner: driver::Context<'a, 'd>) -> Self {
        Self {
            inner,
            access: marker::PhantomData,
        }
    }

    /// Narrows retained authority to the exact capability declared by one
    /// statically selected manifold callback.
    pub fn narrow<A>(&mut self) -> Context<'_, 'd, A> {
        Context {
            inner: self.inner.reborrow(),
            access: marker::PhantomData,
        }
    }

    pub fn reborrow(&mut self) -> Context<'_, 'd, Retained> {
        self.narrow()
    }

    /// # Safety
    /// The exact pinned owner must retain every resource borrowed by `entry`
    /// through terminal completion or driver quiescence.
    pub unsafe fn submit_file<'borrow, Tag, C>(
        self,
        slots: &flight::Slots<'d, Tag>,
        entry: fs::Submission<'borrow, 'd, Tag, C>,
    ) -> Result<flight::Flight<'d, C>, SubmitError>
    where
        'd: 'borrow,
        Tag: route::Tag,
        C: kind::Flight,
    {
        // SAFETY: the caller retains every borrowed resource in the exact
        // installed owner through terminal completion or driver quiescence.
        unsafe { slots.try_file(self.inner, entry) }
    }
}

impl<'a, 'd> ops::Deref for Context<'a, 'd, Plain> {
    type Target = driver::Context<'a, 'd>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<'a, 'd> ops::DerefMut for Context<'a, 'd, Plain> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl<'a, 'd> ops::Deref for Context<'a, 'd, Retained> {
    type Target = driver::Context<'a, 'd>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<'a, 'd> ops::DerefMut for Context<'a, 'd, Retained> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

/// Installation behavior owned by a pinned value with a real setup event.
pub trait Install<'d> {
    fn install(self: pin::Pin<&mut Self>);
}

/// Statically selected installation capability for one manifold.
pub trait Installs<'d, M> {
    fn call<'app, 'owner>(
        install: executor::raw::Install<'app, 'owner, 'd, M>,
    ) -> executor::raw::Install<'app, 'owner, 'd, M>;
}

/// Pinned field projection used to compose inner lifecycle capabilities.
pub trait Projection<'d> {
    type Inner;

    fn inner(self: pin::Pin<&Self>) -> pin::Pin<&Self::Inner>;

    fn inner_mut(self: pin::Pin<&mut Self>) -> pin::Pin<&mut Self::Inner>;
}

/// Installation capability inherited through one pinned field projection.
pub struct Projected<M>(marker::PhantomData<fn() -> M>);

impl<'d, M> Installs<'d, M> for Projected<M>
where
    M: Projection<'d>,
    M::Inner: Manifold<'d>,
{
    fn call<'app, 'owner>(
        install: executor::raw::Install<'app, 'owner, 'd, M>,
    ) -> executor::raw::Install<'app, 'owner, 'd, M> {
        let (mut owner, proof) = install.into_parts();
        let child = executor::raw::Install::new(Projection::inner_mut(owner.as_mut()), proof);
        let proof = <<M::Inner as Manifold<'d>>::Install as Installs<'d, M::Inner>>::call(child)
            .into_install();
        executor::raw::Install::new(owner, proof)
    }
}

impl<'d, M> executor::raw::Finishes<'d, M> for Projected<M>
where
    M: Projection<'d>,
    M::Inner: Manifold<'d>,
{
    fn call<'app, 'finish, 'owner, 'epoch>(
        finish: executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, M>,
    ) -> executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, M> {
        let (mut owner, install, proof) = finish.into_parts();
        let child =
            executor::raw::Finish::new(Projection::inner_mut(owner.as_mut()), install, proof);
        let (install, proof) = <<M::Inner as Manifold<'d>>::Finish as executor::raw::Finishes<
            'd,
            M::Inner,
        >>::call(child)
        .into_finish();
        executor::raw::Finish::new(owner, install, proof)
    }
}

impl<'d, M> Installs<'d, M> for Plain
where
    M: Install<'d>,
{
    fn call<'app, 'owner>(
        install: executor::raw::Install<'app, 'owner, 'd, M>,
    ) -> executor::raw::Install<'app, 'owner, 'd, M> {
        let (mut owner, proof) = install.into_parts();
        Install::install(owner.as_mut());
        executor::raw::Install::new(owner, proof)
    }
}

/// # Safety
/// The owner remains pinned through `shutdown` and `finish`; deferred events
/// and borrowed lifecycle contexts may not escape their dispatch call.
/// `PROGRESS` and query results must describe the owner's complete live work.
pub unsafe trait Manifold<'d>: Sized {
    /// Canonical route identity installed for this manifold.
    type Route: route::App;

    /// Exact number of coordinator probes needed to observe one idle sweep.
    /// The count remains fixed from installation through finish.
    const COORDS: usize;

    /// Statically selected completion capability.
    type Dispatch: event::Set<'d, Self, Self::Route>;
    /// Statically selected installation capability.
    type Install: Installs<'d, Self>;
    /// Statically selected finalization capability.
    type Finish: executor::raw::Finishes<'d, Self>;
    /// Statically selected activation capability.
    type Activate: Wakes<'d, Self, Self::Route>;
    /// Driver authority required immediately before parking.
    type PrePark;
    /// Driver authority required while shutting down.
    type Shutdown;

    fn progress<const STOP: bool>(
        self: pin::Pin<&Self>,
        _: executor::raw::Progress<'_, '_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ops::ControlFlow<()> {
        ops::ControlFlow::Continue(())
    }

    /// # Safety
    /// The enclosing exact dispatcher must have installed this pinned owner.
    unsafe fn pre_park<'a, 'turn>(
        self: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut Context<'_, 'd, Self::PrePark>,
    ) -> pin::Pin<&'a mut Self>;

    fn shutdown<'a, 'turn>(
        self: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut Context<'_, 'd, Self::Shutdown>,
    ) -> pin::Pin<&'a mut Self>;
}

const _: () = {
    assert!(
        std::mem::size_of::<Context<'_, '_, Plain>>()
            == std::mem::size_of::<driver::Context<'_, '_>>()
    );
    assert!(
        std::mem::align_of::<Context<'_, '_, Plain>>()
            == std::mem::align_of::<driver::Context<'_, '_>>()
    );
    assert!(
        std::mem::size_of::<Context<'_, '_, Retained>>()
            == std::mem::size_of::<driver::Context<'_, '_>>()
    );
    assert!(
        std::mem::align_of::<Context<'_, '_, Retained>>()
            == std::mem::align_of::<driver::Context<'_, '_>>()
    );
};

/// Exact top-level installation authority for one coordination step.
#[repr(transparent)]
pub struct Installed<'step, 'd: 'step, T: ?Sized> {
    owner: pin::Pin<&'step mut T>,
    driver: marker::PhantomData<fn(&'d ()) -> &'d ()>,
}

impl<'step, 'd: 'step, T: ?Sized> Installed<'step, 'd, T> {
    pub(in crate::app::dispatch::raw) fn new(owner: pin::Pin<&'step mut T>) -> Self {
        Self {
            owner,
            driver: marker::PhantomData,
        }
    }

    pub fn as_ref(&self) -> pin::Pin<&T> {
        self.owner.as_ref()
    }

    pub fn as_mut(&mut self) -> pin::Pin<&mut T> {
        self.owner.as_mut()
    }

    pub fn project<'a, U: ?Sized>(
        &'a mut self,
        project: impl FnOnce(pin::Pin<&'a mut T>) -> pin::Pin<&'a mut U>,
    ) -> Loan<'a, 'd, U> {
        self.project_with(|owner| (project(owner), ())).0
    }

    /// Projects one installed field while retaining a disjoint companion.
    pub fn project_with<'a, U: ?Sized, V>(
        &'a mut self,
        project: impl FnOnce(pin::Pin<&'a mut T>) -> (pin::Pin<&'a mut U>, V),
    ) -> (Loan<'a, 'd, U>, V) {
        let (owner, value) = project(self.owner.as_mut());
        (Loan::new(owner), value)
    }
}

const _: () = {
    assert!(mem::size_of::<Installed<'_, '_, ()>>() == mem::size_of::<usize>());
    assert!(mem::align_of::<Installed<'_, '_, ()>>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Option<Installed<'_, '_, ()>>>() == mem::size_of::<usize>());
    assert!(mem::align_of::<Option<Installed<'_, '_, ()>>>() == mem::align_of::<usize>());
};

/// Exclusive subowner access bounded by one coordination step.
#[repr(transparent)]
pub struct Loan<'step, 'd: 'step, T: ?Sized> {
    owner: pin::Pin<&'step mut T>,
    driver: marker::PhantomData<fn(&'d ()) -> &'d ()>,
}

impl<'step, 'd: 'step, T: ?Sized> Loan<'step, 'd, T> {
    pub(in crate::app::dispatch::raw) fn new(owner: pin::Pin<&'step mut T>) -> Self {
        Self {
            owner,
            driver: marker::PhantomData,
        }
    }

    pub fn into_pin(self) -> pin::Pin<&'step mut T> {
        self.owner
    }
}

impl<'call, 'step: 'call, 'watch, 'w, 'd: 'step + 'w, ID, A, E>
    From<&'call mut Installed<'step, 'd, listener::Listener<'watch, 'w, 'd, ID, A, E>>>
    for Loan<'call, 'd, A>
where
    ID: route::Identity,
    A: listener::handler::Application<'d, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    fn from(
        owner: &'call mut Installed<'step, 'd, listener::Listener<'watch, 'w, 'd, ID, A, E>>,
    ) -> Self {
        Self::new(owner.as_mut().project().app)
    }
}

const _: () = {
    assert!(mem::size_of::<Loan<'static, 'static, ()>>() == mem::size_of::<usize>());
    assert!(mem::align_of::<Loan<'static, 'static, ()>>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Option<Loan<'static, 'static, ()>>>() == mem::size_of::<usize>());
    assert!(mem::align_of::<Option<Loan<'static, 'static, ()>>>() == mem::align_of::<usize>());
};

/// A coordination view rooted in one exactly installed manifold.
///
/// # Safety
/// The view must not move or release storage backed by the installed owner.
pub unsafe trait Control<'d>: Manifold<'d> {
    type View<'step>
    where
        Self: 'step,
        'd: 'step;

    fn view<'step>(owner: Installed<'step, 'd, Self>) -> Self::View<'step>
    where
        'd: 'step;

    /// # Safety
    /// `owner` is the exact root projection installed for all of `'d`.
    unsafe fn root<'step>(owner: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        Self::view(Installed::new(owner))
    }
}
