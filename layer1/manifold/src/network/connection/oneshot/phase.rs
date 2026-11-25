use std::mem;

use dope_core::{
    driver,
    driver::{result, retained::flight, route, route::Identity, schedule::clock},
    io::{
        event::net::socket::{Completion, Failure, Finished},
        fd::handles,
        socket,
        socket::option,
    },
};
use o3::base::time::Positive;

use crate::network::connection::oneshot::Error;
use crate::network::connection::oneshot::states::{ConnectRetry, Connecting, Creating, Sending};

pub(super) enum Retry<'d> {
    Connect(Dial<'d>),
    Send(SendProgress<'d>),
    Idle,
}
pub(super) enum Socket<'d> {
    Pending,
    Cancelled(handles::Descriptor<'d>),
    Retry,
    Failed(Error, handles::Descriptor<'d>),
    Finished(Error),
    Stale,
}
pub(super) enum Dial<'d> {
    Pending,
    Retry(result::SubmitError),
    Failed(Error, handles::Descriptor<'d>),
}
pub(super) enum Progress<'d> {
    Connected(clock::Deadline<'d>, SendProgress<'d>),
    Failed(Error, handles::Descriptor<'d>),
    Cancelled(handles::Descriptor<'d>),
}
pub(super) enum SendProgress<'d> {
    Complete(handles::Descriptor<'d>),
    Submitted,
    Retry(result::SubmitError),
    Cancelled(handles::Descriptor<'d>),
    Failed(Error, handles::Descriptor<'d>),
}
pub(super) enum Phase<'d> {
    Creating(Creating<'d>),
    ConnectRetry(ConnectRetry<'d>),
    Connecting(Connecting<'d>),
    SendRetry(handles::Descriptor<'d>),
    Sending(Sending<'d>),
    Retired,
}

impl<'d> Phase<'d> {
    pub(super) fn creating(
        socket: handles::Creation<'d>,
        opts: option::Set,
        window: Positive,
    ) -> Self {
        Self::Creating(Creating {
            socket,
            options: opts,
            send_window: window,
        })
    }

    pub(super) fn socket<ID: Identity, A: socket::Prepared>(
        self,
        done: Completion<'d>,
        addr: &A,
        target: route::Target<'d, ID>,
        slots: &flight::Slots<'d, ID>,
        driver: &mut driver::Context<'_, 'd>,
        stopped: bool,
    ) -> (Self, Socket<'d>) {
        let build = match self {
            Self::Creating(build) => build,
            state => {
                done.reclaim();
                return (state, Socket::Stale);
            }
        };
        let Creating {
            socket,
            options: opts,
            send_window: window,
        } = build;
        let fd = match done.try_finish(socket) {
            Ok(Finished::Created(fd)) if stopped => {
                return (Self::Retired, Socket::Cancelled(fd));
            }
            Ok(Finished::Created(fd)) => fd,
            Ok(Finished::Failed(Failure::Create(error))) => {
                return (Self::Retired, Socket::Finished(Error::Socket(error)));
            }
            Ok(Finished::Failed(Failure::Retired)) => {
                return (Self::Retired, Socket::Finished(Error::Abandoned));
            }
            Err(mismatch) => {
                let socket = mismatch.reclaim();
                return (Self::creating(socket, opts, window), Socket::Stale);
            }
        };
        let (state, dial) = ConnectRetry {
            fd,
            options: opts,
            send_window: window,
        }
        .submit(addr, target, slots, driver);
        let outcome = match dial {
            Dial::Pending => Socket::Pending,
            Dial::Retry(_) => Socket::Retry,
            Dial::Failed(error, fd) => Socket::Failed(error, fd),
        };
        (state, outcome)
    }
}

const _: () = assert!(mem::size_of::<Phase<'static>>() <= 88);
