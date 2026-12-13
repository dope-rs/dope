use crate::{
    conn::life::tls::{Pool, clients},
    errors,
    runtime::mux::auth::Permit,
};

pub trait Admit<T>: Sized {
    type Authority;

    fn matches(&self, auth: &clients::Authority) -> bool;
    fn source(&self) -> Self::Authority;
    fn reserve(self) -> Result<Option<T>, errors::Preflight> {
        Ok(None)
    }
}

impl<T> Admit<T> for () {
    type Authority = ();

    fn matches(&self, _: &clients::Authority) -> bool {
        true
    }

    fn source(&self) -> Self::Authority {
        *self
    }
}

impl<'auth, T> Admit<T> for &'auth clients::Authority {
    type Authority = &'auth clients::Authority;

    fn matches(&self, auth: &clients::Authority) -> bool {
        clients::Authority::matches(self, auth)
    }

    fn source(&self) -> Self::Authority {
        self
    }
}

impl<'tls> Admit<Permit<'tls>> for &'tls Pool<clients::Authority> {
    type Authority = &'tls clients::Authority;

    fn matches(&self, auth: &clients::Authority) -> bool {
        self.authority().matches(auth)
    }

    fn source(&self) -> Self::Authority {
        self.authority()
    }

    fn reserve(self) -> Result<Option<Permit<'tls>>, errors::Preflight> {
        self.permit().map(Some).ok_or(errors::Preflight::Capacity)
    }
}
