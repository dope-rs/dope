use crate::common::suite::mux::dispatch::Capture;
use dope_quic::runtime::endpoint::Endpoint;

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'d> {
    #[pin]
    #[app(control)]
    pub server: Endpoint<'d, 0, Capture<'d>>,
    #[pin]
    #[app(control)]
    pub client: Endpoint<'d, 1, Capture<'d, 1>>,
}
