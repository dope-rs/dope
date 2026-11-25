use dope_core::{
    driver::{
        self,
        result::SubmitCause,
        retained::flight,
        route::{self, Identity, kind},
    },
    io::{
        fd::handles,
        socket::{self, option, pending},
        transfer,
    },
};
use o3::base::time::Positive;

use crate::network::connection;
use crate::network::connection::oneshot::{Error, phase};
use crate::network::connection::oneshot::phase::Phase;

pub(super) struct Creating<'d> {
    pub(super) socket: handles::Creation<'d>,
    pub(super) options: option::Set,
    pub(super) send_window: Positive,
}
pub(super) struct ConnectRetry<'d> {
    pub(super) fd: handles::Descriptor<'d>,
    pub(super) options: option::Set,
    pub(super) send_window: Positive,
}
pub(super) struct Connecting<'d> {
    pub(super) pending: pending::Connection<'d>,
    pub(super) send_window: Positive,
}
pub(super) struct Sending<'d> {
    pub(super) fd: handles::Descriptor<'d>,
    pub(super) flight: flight::Flight<'d, kind::Send>,
    pub(super) bytes: transfer::NonZero,
}

impl<'d> ConnectRetry<'d> {
    pub(super) fn submit<ID: Identity, A: socket::Prepared>(
        self,
        addr: &A,
        target: route::Target<'d, ID>,
        slots: &flight::Slots<'d, ID>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> (Phase<'d>, phase::Dial<'d>) {
        let Self {
            fd,
            options: opts,
            send_window: window,
        } = self;
        match connection::connect(fd, addr, target, slots, driver.reborrow(), opts) {
            Ok(pending) => (
                Phase::Connecting(Connecting {
                    pending,
                    send_window: window,
                }),
                phase::Dial::Pending,
            ),
            Err(reject) => {
                let (fd, cause) = reject.into_parts();
                match cause {
                    pending::Cause::Submit(error) => match error.cause() {
                        SubmitCause::Full => (
                            Phase::ConnectRetry(Self {
                                fd,
                                options: opts,
                                send_window: window,
                            }),
                            phase::Dial::Retry(error),
                        ),
                        SubmitCause::IdentityExhausted => (
                            Phase::Retired,
                            phase::Dial::Failed(Error::Submit(error), fd),
                        ),
                    },
                    pending::Cause::Option(error) => (
                        Phase::Retired,
                        phase::Dial::Failed(Error::Option(error), fd),
                    ),
                }
            }
        }
    }
}
