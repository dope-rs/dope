use std::{cell::Cell, rc::Rc};

use dope_core::driver::{
    self,
    route::KeyTag,
    schedule::{self, ready},
};
use dope_manifold::client::close::Request as _;
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt, close, conn, open,
        session::{
            self,
            response::{flow::Pending, work},
        },
    },
    network::{conn::egress, wire::Identity},
};
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::{base::cell::region, buffer::resident, mem::slot};

use crate::common::manifold::client::{
    Error,
    switch::{decode::Error::Consume, terminal::plain::Decode},
};

pub struct Traffic<'a> {
    pub(crate) body: &'a [u8; 1],
    pub(crate) left: Rc<Cell<usize>>,
    pub(crate) at_resume: Rc<Cell<usize>>,
    pub(crate) resumed: Gate,
    pub(crate) drained: Gate,
    pub(crate) errors: Rc<Trace<Error, 8>>,
}

impl<'a: 'd, 'w, 'd: 'w> app::Application<'w, 'd, Identity> for Traffic<'a> {
    type ConnState = ();
    type Continuation = resume::Retained;
    type Receipt = ();
    type Connect = Full;
    type Failure = Observed;
    type Requests = request::Enabled;
    type Send = &'a [u8];

    fn settled(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        payload: slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.drained.hit();
    }

    fn io_fail(
        &mut self,
        cause: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        self.errors.record(Error::Receive(cause));
    }

    fn quarantine(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut (),
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
    }
}

impl<'a: 'd, 'w, 'd: 'w> session::Parser<'w, 'd, Identity> for Traffic<'a> {
    type Codec = Decode;
    type Pending = ();

    fn codec(&self) -> &Decode {
        &Decode
    }

    fn decode<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, Identity>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        ready: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.next(work, false)? {
            return Ok(false);
        }
        let (source, _, _, _) = input.parts();
        match Decode::select(source) {
            Ok(Some((_, selected))) => {
                selected.commit();
                let target = input.direct();
                self.left.set(3 * schedule::LIMIT);
                ready.wake();
                *target = Pending::Ready(());
                Ok(true)
            }
            Ok(None) => input.wait(Some(2)),
            Err(cause) => {
                self.errors.record(Error::Decode(Consume(cause)));
                close.request(close::Directive::cut_final(close::Reason::Protocol));
                input.direct();
                Ok(false)
            }
        }
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, Identity>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.admit(work) {
            return Ok(false);
        }
        input.clear(&Decode);
        Ok(true)
    }

    fn resume<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, Identity>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut A,
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, _, _, pending) = input.parts();
        match pending {
            Pending::Ready(_) | Pending::Blocked(_) => {}
            Pending::Idle(_) | Pending::InputReady | Pending::InputBlocked => return,
        }
        self.at_resume.set(self.left.get());
        self.resumed.hit();
        *pending = Pending::default();
    }
}

impl<'a: 'd, 'w, 'd: 'w> app::Requests<'w, 'd, Identity> for Traffic<'a> {
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, KeyTag<0>, Self, Identity>,
        requests: &mut request::Requests<'_, '_, 'd, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        while let Some(left) = self.left.get().checked_sub(1) {
            let value = match egress::NonEmpty::try_new(self.body.as_slice()) {
                Ok(value) => value,
                Err(rejected) => {
                    self.errors
                        .record(Error::Enqueue((*rejected.error()).into()));
                    return;
                }
            };
            match requests.admit(value) {
                Ok(request::Admission::Ready(ready)) => {
                    self.left.set(left);
                    ready.push();
                }
                Err(_) | Ok(request::Admission::Saturated(_)) => break,
                Ok(request::Admission::Rejected(rejected)) => {
                    self.errors.record(Error::Admit(rejected.into_parts().1));
                    break;
                }
            }
        }
    }
}

impl<'a: 'd, 'w, 'd: 'w> app::Connected<'w, 'd, Identity> for Traffic<'a> {
    fn connect(
        &mut self,
        _: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
    }
}

impl<'a: 'd, 'w, 'd: 'w> app::Failed<'w, 'd, Identity> for Traffic<'a> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.errors.record(Error::Connect(cause));
    }
}

impl<'a: 'd, 'w, 'd: 'w> app::Exhausted<'w, 'd, Identity> for Traffic<'a> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.errors.record(Error::Exhaust(cause));
    }
}
