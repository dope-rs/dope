use std::{ops::ControlFlow, pin};

use dope_core::driver::{route, route::Identity, schedule};
use dope_runtime::executor;
use o3::buffer;

use crate::{
    app::{dispatch, dispatch::event},
    network::{
        datagram,
        datagram::{hook, hook::ingress, send},
    },
};

// SAFETY: the endpoint owns all retained socket phases through finish.
unsafe impl<'d, ID: Identity, H, B: buffer::Residency + buffer::raw::Source, M: send::Mode>
    dispatch::raw::Manifold<'d> for datagram::Endpoint<'d, ID, H, B, M>
where
    H: datagram::Ingress<'d, ID>,
    H::Hooks: hook::Bundle<Buffer = B, Send = M>,
    <H::Hooks as hook::Bundle>::Install:
        dispatch::raw::Installs<'d, datagram::Endpoint<'d, ID, H, B, M>>,
    <H::Hooks as hook::Bundle>::Shutdown:
        hook::Shutdown<'d, ID, H, <H::Hooks as hook::Bundle>::Settlement>,
    <H::Hooks as hook::Bundle>::Finalize:
        hook::Finalize<'d, ID, H, <H::Hooks as hook::Bundle>::Settlement>,
    <H::Hooks as hook::Bundle>::Drive: hook::raw::Drive<'d, ID, H, <H::Hooks as hook::Bundle>::Settlement>
        + hook::Schedule<'d, ID, H>,
    H::Mode: ingress::Mode<<H::Hooks as hook::Bundle>::Settlement>,
    <H::Mode as ingress::Mode<<H::Hooks as hook::Bundle>::Settlement>>::Dispatch:
        event::Set<'d, datagram::Endpoint<'d, ID, H, B, M>, ID>,
{
    type Route = ID;
    type Dispatch = <H::Mode as ingress::Mode<<H::Hooks as hook::Bundle>::Settlement>>::Dispatch;
    type Install = <H::Hooks as hook::Bundle>::Install;
    type Finish = Self;
    type Activate = dispatch::raw::Plain;
    type PrePark = dispatch::raw::Retained;
    type Shutdown = dispatch::raw::Plain;

    const COORDS: usize = <<H::Hooks as hook::Bundle>::Drive as hook::raw::Drive<
        'd,
        ID,
        H,
        <H::Hooks as hook::Bundle>::Settlement,
    >>::COORDS;

    unsafe fn pre_park<'a, 'turn>(
        self: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::PrePark>,
    ) -> pin::Pin<&'a mut Self> {
        // SAFETY: the caller retains this exact installed endpoint through quiescence.
        unsafe {
            <<H::Hooks as hook::Bundle>::Drive as hook::raw::Drive<
                'd,
                ID,
                H,
                <H::Hooks as hook::Bundle>::Settlement,
            >>::pre_park(self, turn, driver)
        }
    }

    fn shutdown<'a, 'turn>(
        self: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::Shutdown>,
    ) -> pin::Pin<&'a mut Self> {
        <<H::Hooks as hook::Bundle>::Shutdown as hook::Shutdown<
            'd,
            ID,
            H,
            <H::Hooks as hook::Bundle>::Settlement,
        >>::shutdown(self, turn, driver)
    }

    fn progress<const STOP: bool>(
        self: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        mut state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let socket = self
            .as_ref()
            .project_ref()
            .socket
            .progress(&view.regions().0, state.as_deref_mut());
        let Some(plan) =
            <<H::Hooks as hook::Bundle>::Drive as hook::Schedule<'d, ID, H>>::select(view.clock())
        else {
            return socket;
        };
        let handler = <<H::Hooks as hook::Bundle>::Drive as hook::Schedule<'d, ID, H>>::progress(
            self,
            plan,
            &view.regions().1,
            if socket.is_continue() { state } else { None },
        );
        socket?;
        handler
    }
}

// SAFETY: activation resumes only the endpoint's pinned receive phase.
unsafe impl<'d, ID: Identity, H, B, M: send::Mode> dispatch::raw::Activate<'d, ID>
    for datagram::Endpoint<'d, ID, H, B, M>
{
    type Access = dispatch::raw::Plain;

    unsafe fn activate<'turn>(
        self: pin::Pin<&mut Self>,
        _: route::Target<'d, ID>,
        _: schedule::Turn<'turn, 'd>,
        _: &mut dispatch::raw::Context<'_, 'd, Self::Access>,
    ) {
        self.project().socket.project().receive.resume();
    }
}

// SAFETY: the installed control borrows this exact pinned endpoint for the view lifetime.
unsafe impl<'d, ID: Identity, H, B, M: send::Mode> dispatch::raw::Control<'d>
    for datagram::Endpoint<'d, ID, H, B, M>
where
    Self: dispatch::raw::Manifold<'d>,
{
    type View<'step>
        = datagram::View<'step, 'd, ID, H, B, M>
    where
        Self: 'step,
        'd: 'step;

    fn view<'step>(owner: dispatch::raw::Installed<'step, 'd, Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        datagram::View::new(owner)
    }
}
