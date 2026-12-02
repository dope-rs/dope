use std::{
    cell::Cell,
    convert::Infallible,
    rc::Rc,
    time::{Duration, Instant},
};

use crate::common::{
    contract::codec,
    manifold::client::{Report, connect::open::First, error},
};
use dope_core::{
    driver::{self, route::KeyTag, schedule::ready},
    io::socket,
};
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt::{self, queue::mailbox},
        close::{self, Reason},
        conn, open as opening,
        session::{self, response::work},
    },
    network::{
        connection::egress,
        wire::{self, failure, open},
    },
    service::bindings::failures::start,
};
use dope_net::tcp::Tcp;
use dope_test::harness::signals::{Gate, LocalGateRef, Progress as _};
use o3::{
    base::{cell::region, time::Positive},
    buffer::{resident, storage::Shared},
    mem::slot,
};

pub const MAX: usize = 1;
pub const IDLE_TIMEOUT: Positive = Positive::from_millis::<150>();
pub const REDIAL_BACKOFF: Duration = Duration::from_millis(20);

#[derive(Debug)]
pub enum Error {
    Flush { connected: u32, empty: bool },
    Quarantine(u32),
    Disconnected(u32),
}

pub struct Probe<'test, F> {
    pub(crate) audit: Rc<Report>,

    pub(crate) timeout: Option<Positive>,
    pub(crate) peer: F,
    pub(crate) gate: LocalGateRef<'test>,
    pub(crate) start: Instant,
    pub(crate) redial: &'test Cell<Option<Duration>>,
    pub(crate) rejected: Option<&'test dyn Fn()>,
    pub(crate) expired: Option<&'test Gate>,
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, F: for<'peer> Fn(socket::View<'peer>, ready::Target<'d>)>
    app::Application<'w, 'd, W> for Probe<'_, F>
{
    type ConnState = ();
    type Continuation = resume::Retained;
    type Receipt = ();
    type Connect = Full;
    type Failure = Observed;
    type Requests = request::Disabled;
    type Send = Shared;
    fn flush(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: ready::Target<'d>,
        sink: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
        _: session::Input,
        _: &W::Connection<'w, KeyTag<0>>,
    ) {
        let conn = self.gate.hits();
        let empty = sink.is_empty();
        if conn == 0 || !empty {
            self.audit.faults.record(error::Error::Probe(Error::Flush {
                connected: conn,
                empty,
            }));
        }
    }
    fn sent(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.audit.record_sent();
    }
    fn cancel(
        &mut self,
        payload: slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.audit.cancelled();
    }
    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Receive(error));
    }
    fn quarantine(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        reason: Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        if let Some(expired) = self.expired
            && matches!(
                reason,
                Reason::Timeout(dope_manifold::client::deadline::Kind::Inbound)
            )
        {
            expired.hit();
        }
        if self.gate.hits() == 0 {
            self.audit
                .faults
                .record(error::Error::Probe(Error::Quarantine(0)));
        }
    }
    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut (),
        _: &Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        if self.gate.hits() == 0 {
            self.audit
                .faults
                .record(error::Error::Probe(Error::Disconnected(0)));
        }
    }
    fn inbound(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &Self::ConnState,
        _: Positive,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        self.timeout
            .map_or(app::Inbound::Quiescent, app::Inbound::Awaiting)
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, F: for<'peer> Fn(socket::View<'peer>, ready::Target<'d>)>
    app::Connected<'w, 'd, W> for Probe<'_, F>
{
    fn connect(
        &mut self,
        activation: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, peer, _, ready) = activation.into_parts();
        (self.peer)(peer, ready);
        self.gate.hit();
        if self.gate.hits() == 2 {
            self.redial.set(Some(self.start.elapsed()));
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, F: for<'peer> Fn(socket::View<'peer>, ready::Target<'d>)>
    app::Failed<'w, 'd, W> for Probe<'_, F>
{
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, F: for<'peer> Fn(socket::View<'peer>, ready::Target<'d>)>
    app::Exhausted<'w, 'd, W> for Probe<'_, F>
{
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Exhaust(cause));
    }
}

impl<'w, 'd: 'w, F: for<'peer> Fn(socket::View<'peer>, ready::Target<'d>)>
    start::Sink<'w, 'd, First, KeyTag<0>, failure::Possible> for Probe<'_, F>
{
    fn fail(
        &self,
        _: attempt::Completion<'_, 'd>,
        _: open::Error<'w, First>,
        _: &mut driver::Local<'d>,
    ) {
        self.rejected.expect("opening rejection observer")();
    }
}

impl<F> AsRef<Report> for Probe<'_, F> {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, F: for<'peer> Fn(socket::View<'peer>, ready::Target<'d>)>
    session::Parser<'w, 'd, W> for Probe<'_, F>
{
    type Codec = codec::Pending;
    type Pending = Infallible;

    fn codec(&self) -> &Self::Codec {
        &codec::Pending
    }

    fn decode<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        _: &conn::Closing,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.next(work, false)? {
            return Ok(false);
        }
        let next = input.wait(None);
        input.direct();
        next
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.admit(work) {
            return Ok(false);
        }
        if !input.parts().0.as_ref().is_empty() {
            close.request(close::Directive::reconnect(Reason::Protocol));
        }
        input.clear(&codec::Pending);
        Ok(true)
    }
}

impl<'source, 'w, 'd: 'w, F: for<'peer> Fn(socket::View<'peer>, ready::Target<'d>)>
    app::Connected<'w, 'd, First, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, u64, (), KeyTag<0>>>
    for Probe<'_, F>
{
    fn connect(
        &mut self,
        activation: conn::Activation<
            '_,
            'd,
            KeyTag<0>,
            &'source mailbox::Domain<'d, Tcp, u64, (), KeyTag<0>>,
        >,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (completion, peer, _, ready) = activation.into_parts();
        let _ = completion.try_settle(());
        (self.peer)(peer, ready);
        self.gate.hit();
        if self.gate.hits() == 2 {
            self.redial.set(Some(self.start.elapsed()));
        }
    }
}

impl<'source, 'w, 'd: 'w, F: for<'peer> Fn(socket::View<'peer>, ready::Target<'d>)>
    app::Failed<'w, 'd, First, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, u64, (), KeyTag<0>>>
    for Probe<'_, F>
{
    fn failed(
        &mut self,
        completion: attempt::Completion<
            '_,
            'd,
            KeyTag<0>,
            &'source mailbox::Domain<'d, Tcp, u64, (), KeyTag<0>>,
        >,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        let _ = completion.try_settle(());
        self.audit.faults.record(error::Error::Connect(cause));
    }
}

impl<'source, 'w, 'd: 'w, F: for<'peer> Fn(socket::View<'peer>, ready::Target<'d>)>
    app::Exhausted<'w, 'd, First, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, u64, (), KeyTag<0>>>
    for Probe<'_, F>
{
    fn exhaust(
        &mut self,
        completion: attempt::Completion<
            '_,
            'd,
            KeyTag<0>,
            &'source mailbox::Domain<'d, Tcp, u64, (), KeyTag<0>>,
        >,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        let _ = completion.try_settle(());
        self.audit.faults.record(error::Error::Exhaust(cause));
    }
}

impl<'source, 'w, 'd: 'w, F: for<'peer> Fn(socket::View<'peer>, ready::Target<'d>)>
    start::Sink<
        'w,
        'd,
        First,
        KeyTag<0>,
        failure::Possible,
        &'source mailbox::Domain<'d, Tcp, u64, (), KeyTag<0>>,
    > for Probe<'_, F>
{
    fn fail(
        &self,
        completion: attempt::Completion<
            '_,
            'd,
            KeyTag<0>,
            &'source mailbox::Domain<'d, Tcp, u64, (), KeyTag<0>>,
        >,
        _: open::Error<'w, First>,
        _: &mut driver::Local<'d>,
    ) {
        let _ = completion.try_settle(());
        self.rejected.expect("opening rejection observer")();
    }
}
