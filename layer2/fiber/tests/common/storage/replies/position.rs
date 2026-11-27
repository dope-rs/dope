use std::cell::Cell;

use dope::core::driver;
use dope::core::driver::route::KeyTag;
use dope::core::io::socket;
use dope::manifold::app::receive;
use dope::manifold::client::open as opening;
use dope::manifold::client::{app, attempt, close, conn};
use dope::manifold::network::connection::egress;
use dope::manifold::network::wire::{Identity, open, terminal};
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::{base::cell::region, buffer, buffer::storage::Shared, mem::rc};

#[derive(Debug)]
pub enum Error {
    Connect(attempt::ConnectFault),
    Exhausted(opening::Exhaustion),
    Receive(dope::core::Errno),
    Input,
    Send,
}

pub struct Session<'a> {
    pub check: for<'d> fn(conn::Id<'d, KeyTag<0>>, &mut region::Token<region::Identity<'d>>),
    pub connected: &'a Gate,
    pub checked: &'a Cell<bool>,
    pub errors: &'a Trace<Error, 4>,
}

impl<'d> app::Application<'d> for Session<'_> {
    type Conn = ();
    type Connect = app::connect::Full;
    type Deferred = app::defer::Controlled;
    type Failure = app::failure::Observed;
    type Wire = Identity;
    type Send = Shared;
    type Input = receive::Borrowed;
    type Requests = app::request::Disabled;

    fn try_conn(&self) -> Result<(), rc::Error> {
        Ok(())
    }
}

impl<'d> app::Receive<'d> for Session<'_> {
    type Continuation = app::resume::Complete;

    fn quiesce<'a>(
        &self,
        barrier: app::Barrier<'a, 'd, KeyTag<0>>,
        _: &mut driver::Local<'d>,
    ) -> app::Drain<'a, 'd, KeyTag<0>> {
        barrier.ready()
    }
}

impl<'d> app::Borrowed<'d> for Session<'_> {
    fn chunk<O, R: buffer::bytes::TryRetain>(
        &mut self,
        _: conn::Ctx<'_, 'd, KeyTag<0>, Identity, (), O>,
        _: egress::Queue<'_, 'd, Shared>,
        _: R,
        _: &mut driver::Local<'d>,
    ) -> app::ChunkOutcome {
        self.errors.record(Error::Input);
        app::ChunkOutcome::failed(receive::Failure::Contract)
    }
}

impl<'w, 'd: 'w> app::Opened<'w, 'd> for Session<'_> {
    fn open(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: open::Error<'w, Identity>,
        _: &mut driver::Local<'d>,
    ) {
        cause.eliminate()
    }
}

impl<'d> app::Connected<'d> for Session<'_> {
    type Activation = app::admit::Automatic;

    fn connected<O>(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        _: socket::Addr,
        conn: conn::Established<'_, 'd, KeyTag<0>, Identity, (), O>,
        _: egress::Queue<'_, 'd, Shared>,
        driver: &mut driver::Local<'d>,
    ) {
        if conn.id().index().into_usize() == 1 {
            (self.check)(conn.id(), driver.region_token());
            self.checked.set(true);
        }
        self.connected.hit();
    }
}

impl<'d> app::Exhausted<'d> for Session<'_> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.errors.record(Error::Exhausted(cause));
    }
}

impl<'d> app::Failed<'d> for Session<'_> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.errors.record(Error::Connect(cause));
    }
}

impl<'w, 'd: 'w> app::Lifecycle<'w, 'd> for Session<'_> {
    fn prepare<O>(
        &mut self,
        _: conn::Ctx<'_, 'd, KeyTag<0>, Identity, (), O>,
        _: bool,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
        _: &<Self::Wire as dope::manifold::network::wire::Spec>::Connection<
            'w,
            dope::core::driver::route::KeyTag<0>,
        >,
    ) {
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.errors.record(Error::Send);
    }

    fn cancel(
        &mut self,
        _: o3::mem::slot::Occupied<'_, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.errors.record(Error::Send);
    }

    fn wire_fail<O>(
        &mut self,
        _: conn::Io<'_, 'd, KeyTag<0>, Identity, (), O>,
        _: egress::Queue<'_, 'd, Shared>,
        cause: terminal::Error<'w, Identity>,
        _: &mut driver::Local<'d>,
    ) {
        cause.eliminate()
    }

    fn io_fail<O>(
        &mut self,
        _: conn::Io<'_, 'd, KeyTag<0>, Identity, (), O>,
        _: egress::Queue<'_, 'd, Shared>,
        error: dope::core::Errno,
        _: &mut driver::Local<'d>,
    ) {
        self.errors.record(Error::Receive(error));
    }

    fn close(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut Self::Conn,
        _: conn::Retire<'_, 'd, KeyTag<0>>,
        _: driver::schedule::app::Work<'_, 'd>,
        _: driver::schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        reason: close::Reason,
        _: &mut driver::Local<'d>,
    ) -> app::CloseOutcome {
        app::CloseOutcome::Complete(close::Directive::permanent(reason))
    }

    fn drained(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut (),
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
    }
}

impl<'d> app::Scheduling<'d> for Session<'_> {}
