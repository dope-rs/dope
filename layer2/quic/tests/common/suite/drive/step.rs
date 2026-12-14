use dope::core::control;
use dope_quic::{
    conn::id,
    runtime::{
        mux::{auth, router::Set},
        routing::Plain,
    },
};

pub(crate) struct Step<'s, 'd: 's, D: control::Project<'d> + 's>(
    pub D::View<'s>,
    pub control::Step<'s, 'd>,
);

type Connections<'a, 'd, const ID: u8> =
    Set<'a, 'd, auth::Owned<Plain, id::Driver<'d>>, (), ID, Vec<u8>>;

impl<'d> Step<'_, 'd, crate::GsoPair<'_, 'd, '_>> {
    pub(crate) fn server(&mut self) -> Connections<'_, 'd, 0> {
        self.0.server.connections(self.1.now())
    }

    pub(crate) fn client(&mut self) -> Connections<'_, 'd, 1> {
        self.0.client.connections(self.1.now())
    }
}
