use std::{marker, mem, pin};

use crate::{
    driver::{
        self,
        life::{self, finish},
        schedule::clock::Sample,
    },
    executor::{self, raw::Plan as _, session},
    topology::lending,
};
use o3::base::cell::{brand, region};

#[pin_project::pin_project(project_ref = StoredRef)]
#[repr(C)]
pub(crate) struct Stored<D, Plan> {
    #[pin]
    pub(crate) app: D,
    pub(crate) park: Plan,
}

pub(crate) struct Backing<'d, D: executor::raw::Layout<'d>> {
    value: mem::ManuallyDrop<region::Value<brand::Identity<'d>, Stored<D, D::ParkPlan>>>,
}

impl<'d, D: executor::raw::App<'d>> Backing<'d, D> {
    pub(crate) fn new(token: &region::Token<brand::Identity<'d>>, value: D) -> Self {
        Self::prepared(token, value, D::ParkPlan::default())
    }

    pub(crate) fn prepared(
        token: &region::Token<brand::Identity<'d>>,
        app: D,
        park: D::ParkPlan,
    ) -> Self {
        let stored = Stored { app, park };
        Self {
            value: mem::ManuallyDrop::new(token.bind(stored)),
        }
    }

    pub(crate) fn pin(
        self: pin::Pin<&Self>,
    ) -> pin::Pin<&region::Value<brand::Identity<'d>, Stored<D, D::ParkPlan>>> {
        // SAFETY: the source Pin prevents Backing from moving, and ManuallyDrop
        // keeps the exact Value allocation live until the owner finishes.
        unsafe { self.map_unchecked(|backing| &*backing.value) }
    }
}

struct Key<'app, 'd: 'app, D> {
    anchor: life::raw::Anchor<'app>,
    driver: marker::PhantomData<*mut &'d ()>,
    owner: marker::PhantomData<*mut D>,
}

unsafe impl<'app, 'd: 'app, D> life::raw::Root<'app> for Key<'app, 'd, D> {
    fn anchor(self) -> life::raw::Anchor<'app> {
        self.anchor
    }
}

impl<'app, 'env: 'd, 'd: 'app, D, Q, Report: crate::io::Report>
    session::App<'app, 'env, 'd, D, Report, Q>
where
    D: executor::raw::App<'d>,
    Q: executor::Startup,
{
    pub(crate) fn install(
        core: &'app mut life::Core<'env, 'd, Q, Report>,
        start: Sample,
        backing: pin::Pin<&'app Backing<'d, D>>,
    ) -> Self {
        let (token, driver, schedule) = core.split();
        schedule.sample(start);
        let stored = backing.pin();
        let key: Key<'app, 'd, D> = Key {
            anchor: life::raw::Anchor::new(),
            driver: marker::PhantomData,
            owner: marker::PhantomData,
        };
        let mut install = life::Install::new(key, driver.driver_ref());
        D::install(token.pin_mut(stored).project().app, install.reborrow());
        Self {
            core,
            stored,
            install,
        }
    }

    pub(crate) fn admit(&mut self) -> Result<(), executor::InstallError<Q::Error>> {
        let result = 'admit: {
            let stored = self.core.token.pin_mut(self.stored).project();
            if let Err(error) = D::admit(
                stored.app.as_ref(),
                &mut driver::settings::claim::Needs::new(),
            ) {
                break 'admit Err(error.into());
            }
            if D::PARK {
                let Some(count) = stored.park.prepare::<D>(stored.app.as_ref()) else {
                    break 'admit Err(executor::InstallError::CoordinatorCountOverflow);
                };
                if let Err(error) = count.admit() {
                    break 'admit Err(error);
                }
            }
            match Q::installed(self.core.source) {
                Ok(()) => Ok(()),
                Err(error) => Err(executor::InstallError::Startup(error)),
            }
        };
        if result.is_err() {
            Q::failed(self.core.source);
        }
        result
    }

    pub(crate) fn shutdown(&mut self, start: Sample) {
        let (token, driver, schedule) = self.core.split();
        let turn = schedule.begin_at(start);
        let mut app = token.pin_mut(self.stored).project().app;
        // SAFETY: the generative client body ended before shutdown of its owner.
        unsafe { D::released(app.as_mut()) };
        D::shutdown(app, turn.turn(), driver);
    }

    /// # Safety
    /// Resume only the exact stopped head and plan returned by child native finish.
    pub(crate) unsafe fn resume(
        core: &'app mut life::Core<'env, 'd, Q, Report>,
        backing: pin::Pin<&'app Backing<'d, D>>,
    ) -> Self {
        let stored = backing.pin();
        let driver = core.driver_ref();
        let key: Key<'app, 'd, D> = Key {
            anchor: life::raw::Anchor::new(),
            driver: marker::PhantomData,
            owner: marker::PhantomData,
        };
        // SAFETY: child native finish ended the loans of this exact stopped parent.
        unsafe { D::released(core.token.pin_mut(stored).project().app) };
        let install = life::Install::new(key, driver);
        Self {
            core,
            stored,
            install,
        }
    }
}

pub(crate) fn retire<'app, 'd: 'app, H, T>(
    stored: pin::Pin<
        &'app region::Value<
            brand::Identity<'d>,
            Stored<H::Joined<T>, <H::Joined<T> as executor::raw::Layout<'d>>::ParkPlan>,
        >,
    >,
    install: life::Install<'app, 'd>,
    token: &mut region::Token<brand::Identity<'d>>,
    finish: &mut finish::Finish<'_, 'd, impl crate::io::Report>,
) -> H::Retired
where
    H: lending::raw::Head<'d>,
    T: executor::raw::App<'d>,
{
    let stored = token.pin_mut(stored).project();
    // SAFETY: the sole stopped App consumed its stored root and Install after native suspension.
    unsafe { H::retire::<T>(stored.app, install, finish, stored.park) }
}
