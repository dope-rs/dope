use crate::common::{
    receive::client::Pull, retry::traces::Immediate, suite::mux::dispatch::Capture,
};
use dope_quic::{
    client::Dialer,
    runtime::{endpoint::Endpoint, receive::Copied},
};
use std::marker::PhantomData;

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
    pub client: Dialer<'pool, 'd, 1, &'events mut Pull<PhantomData<Copied>>, Immediate>,
}
