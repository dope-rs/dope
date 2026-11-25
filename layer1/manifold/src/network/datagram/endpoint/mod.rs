use std::{mem, net, ops, pin};

use dope_core::{
    driver::route::{Identity, KeyTag},
    io::{datagram::Residency, event::Selected},
};
use dope_runtime::executor;
use o3::buffer::{self, pool};

use crate::{
    app::dispatch::{self, event},
    network::datagram::{
        self,
        hook::{self, ingress},
        send,
    },
};

#[pin_project::pin_project]
pub struct Endpoint<'d, ID: Identity, H, B = pool::Cursor, M: send::Mode = send::Plain> {
    #[pin]
    pub(in crate::network::datagram) socket: super::Socket<'d, ID, B, M>,
    #[pin]
    pub(in crate::network::datagram) handler: H,
}

impl<'d, ID: Identity, H, B: buffer::Residency + buffer::raw::Source, M: send::Mode>
    executor::raw::Finishes<'d, Self> for Endpoint<'d, ID, H, B, M>
where
    H: datagram::Ingress<'d, ID>,
    H::Hooks: hook::Bundle<Buffer = B, Send = M>,
    <H::Hooks as hook::Bundle>::Finalize:
        hook::Finalize<'d, ID, H, <H::Hooks as hook::Bundle>::Settlement>,
{
    fn call<'app, 'finish, 'owner, 'epoch>(
        finish: executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self>,
    ) -> executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self> {
        let (owner, install, proof) = finish.into_parts();
        let owner = <<H::Hooks as hook::Bundle>::Finalize as hook::Finalize<
            'd,
            ID,
            H,
            <H::Hooks as hook::Bundle>::Settlement,
        >>::finalize(owner, proof);
        executor::raw::Finish::new(owner, install, proof)
    }
}

impl<'d, ID: Identity, H, B: buffer::Residency + buffer::raw::Source, M: send::Mode>
    event::Complete<'d> for Endpoint<'d, ID, H, B, M>
where
    H: datagram::Ingress<'d, ID, Mode = ingress::Access> + datagram::Access<'d, ID>,
    H::Hooks: hook::Bundle<Buffer = B, Send = M, Settlement = hook::Disabled>,
{
    fn dispatch<'event>(
        mut endpoint: pin::Pin<&mut Self>,
        event: executor::raw::Dispatch<'event, 'd>,
    ) -> ops::ControlFlow<executor::raw::Occupied<'event, 'd>> {
        let this = endpoint.as_mut().project();
        let mut socket = this.socket;
        match event.select() {
            Selected::Recv(member) => {
                if let Some(packet) = socket.as_mut().project().receive.route(member)? {
                    this.handler.packet(packet, socket.as_mut());
                }
                ops::ControlFlow::Continue(())
            }
            Selected::Send(member) => socket.release(member),
            other => ops::ControlFlow::Break(other.into_event()),
        }
    }
}

impl<'d, ID: Identity, H, B: buffer::Residency + buffer::raw::Source, M: send::Mode>
    event::Drive<'d> for Endpoint<'d, ID, H, B, M>
where
    H: datagram::Ingress<'d, ID>,
    H::Hooks: hook::Bundle<Buffer = B, Send = M>,
    H::Mode: ingress::Drive<'d, ID, H, <H::Hooks as hook::Bundle>::Settlement>,
{
    type Access = dispatch::raw::Plain;

    fn dispatch<'event>(
        mut endpoint: pin::Pin<&mut Self>,
        event: executor::raw::Dispatch<'event, 'd>,
        mut driver: dispatch::raw::Context<'_, 'd, Self::Access>,
    ) -> ops::ControlFlow<executor::raw::Occupied<'event, 'd>> {
        let clock = driver.driver_ref().clock();
        let this = endpoint.as_mut().project();
        <H::Mode as ingress::Drive<'d, ID, H, <H::Hooks as hook::Bundle>::Settlement>>::dispatch(
            this.socket,
            event,
            this.handler,
            clock,
            driver.state_token(),
        )
    }
}

impl<'d, ID: Identity, H, B, M: send::Mode> Endpoint<'d, ID, H, B, M> {
    pub fn handler(&self) -> &H {
        &self.handler
    }

    pub fn handler_mut(self: pin::Pin<&mut Self>) -> pin::Pin<&mut H> {
        self.project().handler
    }

    /// Borrows the pinned handler and socket exclusively for the same endpoint borrow.
    pub fn split(
        self: pin::Pin<&mut Self>,
    ) -> (pin::Pin<&mut H>, pin::Pin<&mut super::Socket<'d, ID, B, M>>) {
        let this = self.project();
        (this.handler, this.socket)
    }

    pub fn local_addr(&self) -> net::SocketAddr {
        self.socket.binding.local_addr()
    }

    pub fn residency(&self) -> Option<Residency> {
        self.socket.receive.residency()
    }
}

const _: () = {
    assert!(
        mem::size_of::<Endpoint<'static, KeyTag<0>, (), pool::Cursor>>()
            == mem::size_of::<super::Socket<'static, KeyTag<0>, pool::Cursor>>()
    );
    assert!(
        mem::size_of::<Endpoint<'static, KeyTag<0>, (), Vec<u8>>>()
            == mem::size_of::<super::Socket<'static, KeyTag<0>, Vec<u8>>>()
    );
};

mod raw;
