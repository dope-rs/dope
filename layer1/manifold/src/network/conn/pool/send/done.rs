use crate::network::conn::{Cause, Setup, setup::Native};
use crate::network::{conn::slot::types, wire};
use dope_core::{
    dope_sys::io::reactor::event::kind,
    driver::route::{self, Identity},
};

pub(crate) struct Done<
    'a,
    'w,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w,
    N: Native<'d> = Setup<'d>,
>(pub(super) &'a mut types::Control<'w, 'd, ID, W, N>);

impl<'a, 'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w, N: Native<'d>>
    Done<'a, 'w, 'd, ID, W, N>
{
    pub(crate) fn select(
        conn: &'a mut types::Control<'w, 'd, ID, W, N>,
        token: route::Erased<'d, kind::Send, impl route::Selection>,
    ) -> Option<Self> {
        conn.engine
            .active
            .get()?
            .matches(token)
            .then_some(Self(conn))
    }

    pub(crate) fn control(&self) -> &types::Control<'w, 'd, ID, W, N> {
        self.0
    }

    pub(crate) fn discard(&mut self, cause: Cause) {
        self.0.discard(cause);
    }
}
