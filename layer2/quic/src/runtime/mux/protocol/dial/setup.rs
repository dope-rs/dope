use crate::{
    conn::{self, life::tls::clients},
    errors,
};

pub(crate) trait Admission<T> {
    type Authority;

    fn matches(&self, auth: &clients::Authority) -> bool;
    fn reserve(self) -> Result<(Self::Authority, Option<T>), errors::Preflight>;
}

impl<T> Admission<T> for () {
    type Authority = ();

    fn matches(&self, _: &clients::Authority) -> bool {
        true
    }

    fn reserve(self) -> Result<((), Option<T>), errors::Preflight> {
        Ok(((), None))
    }
}

impl<'auth, T> Admission<T> for &'auth clients::Authority {
    type Authority = &'auth clients::Authority;

    fn matches(&self, auth: &clients::Authority) -> bool {
        clients::Authority::matches(self, auth)
    }

    fn reserve(self) -> Result<(Self::Authority, Option<T>), errors::Preflight> {
        Ok((self, None))
    }
}

impl<'tls> Admission<conn::life::tls::Permit<'tls>> for &'tls clients::Pool {
    type Authority = &'tls clients::Authority;

    fn matches(&self, auth: &clients::Authority) -> bool {
        self.authority().matches(auth)
    }

    #[inline]
    fn reserve(
        self,
    ) -> Result<(Self::Authority, Option<conn::life::tls::Permit<'tls>>), errors::Preflight> {
        Ok((self.authority(), Some(clients::Pool::reserve(self)?)))
    }
}
