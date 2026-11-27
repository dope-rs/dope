use std::pin;

use dope_core::driver::route::Identity;
use crate::network::wire;
use crate::network::wire::domain;
use o3::depot::capacity;

use crate::{
    app::env,
    network::{
        listener,
        listener::{conn, handler},
    },
};

#[repr(transparent)]
pub struct Control<'step, 'watch, 'w, 'd: 'w, ID: Identity, A, E>
where
    'd: 'step,
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    pub(in crate::network::listener) inner:
        pin::Pin<&'step mut listener::Listener<'watch, 'w, 'd, ID, A, E>>,
}

impl<'step, 'watch, 'w, 'd: 'w, ID: Identity, A, E> Control<'step, 'watch, 'w, 'd, ID, A, E>
where
    'd: 'step,
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    pub fn watch(&self) -> &'watch listener::Watch<'d> {
        self.inner.as_ref().get_ref().watch()
    }

    pub fn reconfigure(
        &mut self,
        config: <<A::Wire as wire::Spec>::Runtime<'w, 'd, ID> as domain::Reconfigure>::Config,
    ) where
        <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>: domain::Reconfigure,
    {
        let this = self.inner.as_mut().project();
        domain::Reconfigure::reconfigure(&mut this.owner.pool.runtime, config);
    }

    pub fn handler_mut(&mut self) -> <A as listener::raw::Control<'d, ID>>::View<'_>
    where
        A: listener::raw::Control<'d, ID>,
    {
        unsafe { <A as listener::raw::Control<'d, ID>>::root(self.inner.as_mut().project().app) }
    }

    pub fn close_after(&mut self, id: conn::Id<'d, ID>) {
        let this = self.inner.as_mut().project();
        if let Some(connection) = this.owner.pool.slab.access().get(id.key().parts()) {
            connection.close_after();
            connection.io().wake_target().wake();
        }
    }

    pub fn len(&self) -> capacity::Count {
        self.inner.as_ref().project_ref().owner.pool.slab.len()
    }

    pub fn conn_mut(&mut self, id: conn::Id<'d, ID>) -> Option<&mut A::Conn> {
        let this = self.inner.as_mut().project();
        let connection = this.owner.pool.slab.access().get(id.key().parts())?;
        Some(&mut connection.state.conn)
    }

    pub fn wake(&mut self, id: conn::Id<'d, ID>) {
        let this = self.inner.as_mut().project();
        let Some(connection) = this.owner.pool.slab.access().get(id.key().parts()) else {
            return;
        };
        connection.io().wake_target().wake();
    }

    pub fn close(&self, id: conn::Id<'d, ID>) {
        self.inner.as_ref().get_ref().close(id);
    }

}
