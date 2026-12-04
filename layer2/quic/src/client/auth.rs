use std::ops::Deref;

use crate::{
    conn::life::tls::clients,
    runtime::{endpoint::owner, mux::auth},
};

pub(super) trait Auth<'d, const ID: u8>: owner::Binding<'d, ID> {
    type Admission<'a>: auth::Admission<
            <Self::Mode as auth::Mode<'d, ID>>::Session,
            Authority: Deref<Target = clients::Authority>,
        >
    where
        Self: 'a;

    fn admission(&self) -> Self::Admission<'_>;
}

impl<'d, const ID: u8> Auth<'d, ID> for clients::Authority {
    type Admission<'a> = &'a Self;

    fn admission(&self) -> Self::Admission<'_> {
        self
    }
}

impl<'tls, 'd, const ID: u8> Auth<'d, ID> for &'tls clients::Pool {
    type Admission<'a>
        = Self
    where
        Self: 'a;

    fn admission(&self) -> Self::Admission<'_> {
        *self
    }
}
