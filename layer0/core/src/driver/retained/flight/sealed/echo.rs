use crate::driver::{
    retained::flight::{self, GENERATION_BITS, INDEX_BITS, Wire},
    route::kind::Class,
};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(transparent)]
pub struct Echo(pub(super) Wire);

impl From<Echo> for u64 {
    fn from(echo: Echo) -> Self {
        echo.0.expose()
    }
}

impl From<Echo> for usize {
    fn from(echo: Echo) -> Self {
        const { assert!(usize::BITS >= u64::BITS) };
        u64::from(echo) as usize
    }
}

impl Echo {
    pub(crate) const BITS: u32 = INDEX_BITS + GENERATION_BITS;

    pub(crate) const fn from_inner(echo: Wire) -> Self {
        Self(echo)
    }
}

impl From<Echo> for Wire {
    fn from(echo: Echo) -> Self {
        echo.0
    }
}

impl<C: Class> From<&flight::raw::Reserved<'_, '_, C>> for Echo {
    fn from(reserved: &flight::raw::Reserved<'_, '_, C>) -> Self {
        Self::from_inner(reserved.reservation.wire())
    }
}
