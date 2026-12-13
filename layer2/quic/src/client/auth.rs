use std::ops::Deref;

use crate::{
    client::build::Routed,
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

impl<'d, const ID: u8> Auth<'d, ID> for &clients::Pool {
    type Admission<'a>
        = Self
    where
        Self: 'a;

    fn admission(&self) -> Self::Admission<'_> {
        *self
    }
}

impl<'d, 'tls, const ID: u8> Auth<'d, ID> for Routed<'tls> {
    type Admission<'a>
        = &'tls clients::Pool
    where
        Self: 'a;

    fn admission(&self) -> Self::Admission<'_> {
        self.0
    }
}
