use dope_sys::{engine::admit, io::reactor::Full};

use crate::{
    Backend, Engine,
    driver::{
        life::native::host::Host,
        retained::flight,
        route,
        route::kind,
    },
};

pub(in crate::driver) type Guard<'a> = <Engine as admit::Admit<Host<Backend>>>::Admission<'a>;

/// Native reserved capacity bound to the exact driver that owns its operation.
#[repr(transparent)]
pub(crate) struct Admission<'a, 'd> {
    native: Guard<'a>,
    driver: route::Brand<'d, Engine>,
}
impl<'a, 'd> Admission<'a, 'd> {
    pub(in crate::driver::life::native) fn try_with<R>(
        engine: &'a mut Engine,
        driver: route::Brand<'d, Engine>,
        use_permit: impl FnOnce(Self) -> R,
    ) -> Result<R, Full> {
        const {
            assert!(std::mem::size_of::<Self>() == std::mem::size_of::<Guard<'a>>());
            assert!(std::mem::align_of::<Self>() == std::mem::align_of::<Guard<'a>>());
        }
        let native = admit::Admit::<Host<Backend>>::try_admit(engine)?;
        Ok(use_permit(Self { native, driver }))
    }

    pub(crate) fn submit<Tag: route::Tag, C: kind::Class>(
        self,
        space: flight::Vacant<'_, 'd, Tag, C>,
        submit: impl FnOnce(Guard<'a>, flight::raw::Echo),
    ) -> flight::Flight<'d, C> {
        let reserve = space.reserve();
        submit(self.native, reserve.key());
        reserve.commit()
    }
}
