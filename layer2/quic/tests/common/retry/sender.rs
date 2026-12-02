use crate::common::suite::{mux::dispatch::Capture, peers::tls::Authentication};
use dope_quic::{
    client::{self, auth},
    runtime::endpoint::Endpoint,
};

use super::traces::Immediate;

pub const PAYLOAD: &[u8] = b"same sender after another connection is full";

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'events, 'd, 'pool> {
    #[pin]
    #[app]
    pub server: Endpoint<'d, 0, Capture<'d>>,
    #[pin]
    #[app(control)]
    pub client:
        client::Dialer<'pool, 'd, 1, &'events mut Authentication<'d, 1>, Immediate, auth::Owned>,
}
