use crate::common::runtime::loopback::{capture::Capture, load::Load};
use dope::core::control;
use dope::core::driver::schedule::{self, clock};
use dope_quic::runtime::endpoint::config::Config;
use dope_quic::{
    conn::life::tls::clients::Authority,
    errors,
    proto::{cid, param},
    runtime::endpoint,
};

pub mod capture;
pub mod load;
pub const CID: [u8; 8] = [0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42];
pub const SERVER_ROUTE: u8 = 0;
pub const CLIENT_ROUTE: u8 = 1;
pub const SATURATED_DATAGRAMS: usize = schedule::LIMIT * 16 + 17;
pub const APPLICATION_PAYLOAD: usize = 1_024;

pub const ENDPOINT: Config = Config {
    max_conns: 1,
    outgoing_capacity: 64,
    outgoing_bytes_capacity: 1 << 20,
    packet_buffer_slots: 64,
    packet_buffer_bytes: u16::MAX as u32,
    cid_rotation: cid::Rotation::disabled(),
    opening_lifetime: None,
};

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
#[coordinate]
pub struct App<'d> {
    #[pin]
    #[app(control)]
    pub server:
        crate::Host<'d, SERVER_ROUTE, Capture<'d, SERVER_ROUTE>, Vec<u8>, endpoint::Run<Load>>,
    #[pin]
    #[app(control)]
    pub client: crate::Host<'d, CLIENT_ROUTE, Capture<'d, CLIENT_ROUTE>>,
    #[dispatcher(state)]
    pub connect: Option<(Authority, param::Set)>,
    #[dispatcher(state)]
    pub gso_active: Option<bool>,
    #[dispatcher(schedule)]
    pub timeout: clock::Deadline<'d>,
}

impl<'d> App<'d> {
    pub fn close_at(&self, now: clock::Moment<'d>) -> Option<clock::Deadline<'d>> {
        let server = self.server.schedule(now).continue_value()?;
        let client = self.client.schedule(now).continue_value()?;
        server
            .into_iter()
            .chain(client)
            .min()
            .map(|at| now.deadline_at(at))
    }

    fn coordinate(mut this: app_coord::Fields<'_, 'd>) -> control::Flow {
        if this.client.handler().is_failed() {
            return control::Flow::Idle;
        }
        if this.gso_active.is_none() {
            let active = this.client.enable_gso().is_ok();
            if !active {
                this.server.disable_gso();
                this.client.disable_gso();
            }
            *this.gso_active = Some(active);
        }
        if this.timeout.is_due(this.step.now()) {
            this.client.handler().timeout();
            return control::Flow::Idle;
        }
        let fair = &this.client.handler().fairness;
        if fair.admitted.get() == fair.target && fair.received.get() == fair.target {
            this.server.seal();
            this.client.seal();
            if let Some(handle) = this.server.sole()
                && let Err(error) = this.server.connections(this.step.now()).try_close(handle)
                && error != errors::Access::Closed
            {
                this.client.handler().fail(load::Failure::Selection(error));
                return control::Flow::Idle;
            }
            if let Some(handle) = this.client.sole()
                && let Err(error) = this.client.connections(this.step.now()).try_close(handle)
                && error != errors::Access::Closed
            {
                this.client.handler().fail(load::Failure::Selection(error));
                return control::Flow::Idle;
            }
            if !this.server.is_empty() || !this.client.is_empty() {
                return control::Flow::More;
            }
            let server = this.server.handler();
            let client = this.client.handler();
            if server.network.is_complete()
                && client.network.is_complete()
                && let Some(stop) = client.stop.take()
            {
                client.finish(stop);
            }
            return control::Flow::Idle;
        }
        if let Some((auth, params)) = this.connect.take()
            && let Err(error) = this.client.connect(
                this.step.now(),
                this.server.local_addr(),
                &auth,
                params,
                CID.to_vec(),
            )
        {
            this.client.handler().fail(load::Failure::Connect(error));
        }
        control::Flow::Idle
    }
}
