use o3::base::cell::region::Identity;

use std::{pin, time};

use dope::core::driver::schedule::clock;
use o3::mem::Rejected;

use crate::client::{self, auth, control::Sender, life, protocol};
use crate::conn::wire::path::local::routes::Admission;
use crate::errors;
use crate::proto::datagram;
use crate::runtime::endpoint::{control::SendError, owner};
use crate::runtime::routing;

impl<'pool, 'd, const ID: u8, P, B, A, C, R> super::Dialer<'pool, 'd, ID, P, B, A, C, R>
where
    P: protocol::Protocol<'d>,
    B: client::Backoff,
    A: auth::Mode,
    A::Binding: owner::Binding<'d, ID>,
    C: client::ConfigSource,
    R: routing::PeerRoute,
{
    /// Existing transport deadlines own capacity wakeup.
    pub(in crate::client) fn next_retry(&self) -> Option<time::Instant> {
        let retry = self.endpoint.handler().lifecycle().next_retry()?;
        match self.endpoint.mux.state.admission() {
            Admission::Retained => None,
            Admission::Available | Admission::Full => Some(retry),
        }
    }

    pub(in crate::client) fn try_due(
        mut self: pin::Pin<&mut Self>,
        scope: Identity<'_>,
        now: clock::Moment<'d>,
    ) -> Option<bool> {
        let retry = self.as_ref().get_ref().next_retry()?;
        if retry > now.into_raw() {
            return None;
        }
        let due = {
            let raw = now.into_raw();
            let endpoint = &self.as_ref().get_ref().endpoint;
            endpoint
                .handler()
                .lifecycle()
                .next_due(endpoint.mux.state.domain().identity(), raw)
        }?;
        enum Failure {
            Fresh(errors::Connect),
            Reconnect(errors::Reconnect),
        }
        let config = self
            .as_mut()
            .project()
            .config
            .config(due.scope(scope.reborrow(), now));
        let Some(config) = config else {
            {
                let raw = now.into_raw();
                self.as_mut()
                    .project()
                    .endpoint
                    .handler_mut()
                    .life_mut()
                    .defer_due(scope.reborrow(), due, raw);
            };
            return Some(false);
        };
        let result = {
            let raw = now.into_raw();
            let mut this = self.as_mut().project();
            let (addr, auth, route) = this.topology.peer(due.slot.index() as usize)?;
            let again = this
                .endpoint
                .as_mut()
                .handler_mut()
                .life_mut()
                .take_again(&due);
            Some(match again {
                Some(again) => auth
                    .reconnect(
                        scope.reborrow(),
                        this.endpoint.as_mut(),
                        config,
                        again,
                        route,
                        raw,
                    )
                    .map_err(Failure::Reconnect),
                None => auth
                    .connect(
                        scope.reborrow(),
                        this.endpoint.as_mut(),
                        *addr,
                        config,
                        route,
                        raw,
                    )
                    .map_err(Failure::Fresh),
            })
        }?;
        match result {
            Ok(handle) => {
                self.project()
                    .endpoint
                    .handler_mut()
                    .life_mut()
                    .bind_due(due, handle);
                Some(true)
            }
            Err(failure) => {
                let error = match failure {
                    Failure::Fresh(error) => error,
                    Failure::Reconnect(failure) => {
                        let (error, again) = failure.into_parts();
                        if let Some(again) = again {
                            self.as_mut()
                                .project()
                                .endpoint
                                .handler_mut()
                                .life_mut()
                                .put_again(&due, again);
                        }
                        error
                    }
                };
                self.failed(scope, due, now, error)
            }
        }
    }

    fn failed(
        self: pin::Pin<&mut Self>,
        scope: Identity<'_>,
        due: life::Due,
        now: clock::Moment<'d>,
        error: errors::Connect,
    ) -> Option<bool> {
        let mut this = self.project();
        this.endpoint
            .as_mut()
            .handler_mut()
            .split()
            .0
            .failed(due.scope(scope.reborrow(), now), error);
        let life = this.endpoint.handler_mut().life_mut();
        life.defer_due(scope, due, now.into_raw());
        Some(false)
    }

    pub(in crate::client) fn drain_events(self: pin::Pin<&mut Self>, budget: usize) -> usize {
        self.project().endpoint.handler_mut().drain_events(budget)
    }

    pub(in crate::client) fn drain_ready(
        self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        budget: usize,
    ) -> usize {
        self.drain_ready_at(now.into_raw(), budget)
    }

    fn drain_ready_at(self: pin::Pin<&mut Self>, now: time::Instant, budget: usize) -> usize {
        let mux = self.project().endpoint.project().mux.project();
        let (bridge, state) = (mux.handler, mux.state);
        bridge.drain_ready(state, now, budget)
    }

    pub(in crate::client) fn recv_datagram(
        self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
    ) -> Result<Option<(client::AttemptId, P::Receive)>, errors::Access> {
        if P::DATAGRAMS == protocol::Datagrams::Push {
            return Ok(None);
        }
        let mux = self.project().endpoint.project().mux.project();
        let (bridge, state) = (mux.handler, mux.state);
        state
            .table
            .pull_datagram(&mut state.binding, bridge, now.into_raw())
    }

    pub(in crate::client) fn recv_stream(
        self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
    ) -> Result<Option<(client::AttemptId, protocol::Stream<P::Receive>)>, errors::Access> {
        if P::STREAMS == protocol::Streams::Push {
            return Ok(None);
        }
        let mux = self.project().endpoint.project().mux.project();
        let (bridge, state) = (mux.handler, mux.state);
        state
            .table
            .pull_stream(&mut state.binding, bridge, now.into_raw())
    }

    pub(super) fn close_at(mut self: pin::Pin<&mut Self>, now: time::Instant) {
        self.as_mut()
            .project()
            .endpoint
            .handler_mut()
            .life_mut()
            .seal();
        self.restart_at(now);
    }

    pub(super) fn restart_at(mut self: pin::Pin<&mut Self>, now: time::Instant) {
        let capacity = self.as_ref().get_ref().endpoint.handler().lifecycle().len();
        for index in 0..capacity {
            let handle = self
                .as_ref()
                .get_ref()
                .endpoint
                .handler()
                .lifecycle()
                .handle_at(index);
            if let Some(handle) = handle {
                let _ = self
                    .as_mut()
                    .project()
                    .endpoint
                    .project()
                    .mux
                    .project()
                    .state
                    .try_close(handle, now);
            }
        }
        self.as_mut().drain_ready_at(now, usize::MAX);
    }

    pub(super) fn try_send_at(
        mut self: pin::Pin<&mut Self>,
        slot: client::SlotId,
        data: Vec<u8>,
        now: time::Instant,
    ) -> Result<(), errors::SendFailure<Vec<u8>>> {
        let Some(handle) = self
            .as_ref()
            .get_ref()
            .endpoint
            .handler()
            .lifecycle()
            .handle(slot)
        else {
            return Err(errors::SendFailure::Closed(data));
        };
        match self
            .as_mut()
            .project()
            .endpoint
            .project()
            .mux
            .project()
            .state
            .try_datagram(handle, data, now)
        {
            Err(errors::SendFailure::Closed(data)) => {
                let _ = self
                    .project()
                    .endpoint
                    .project()
                    .mux
                    .project()
                    .state
                    .try_close(handle, now);
                Err(errors::SendFailure::Closed(data))
            }
            result => result,
        }
    }

    pub(super) fn try_pool_at(
        mut self: pin::Pin<&mut Self>,
        slot: client::SlotId,
        packet: datagram::Packet<'pool>,
        now: time::Instant,
    ) -> Result<(), errors::SendFailure<datagram::Packet<'pool>>> {
        let Some(handle) = self
            .as_ref()
            .get_ref()
            .endpoint
            .handler()
            .lifecycle()
            .handle(slot)
        else {
            return Err(errors::SendFailure::Closed(packet));
        };
        let sender = match self.as_mut().project().endpoint.try_sender(now) {
            Ok(sender) => Sender::new(sender),
            Err(SendError::Full) => {
                return Err(errors::SendFailure::Full(packet));
            }
            Err(SendError::Closed) => {
                let _ = self
                    .project()
                    .endpoint
                    .project()
                    .mux
                    .project()
                    .state
                    .try_close(handle, now);
                return Err(errors::SendFailure::Closed(packet));
            }
        };
        sender.try_send(slot, packet).map_err(Rejected::discard)
    }
}
