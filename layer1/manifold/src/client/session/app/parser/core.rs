use std::ops::ControlFlow;

use dope_core::driver::{route::Identity, schedule::app};
use crate::network::wire;
use flow::Policy as _;
use o3::buffer::resident;
use response::Mode as _;

use crate::{
    app::receive::Failure,
    client::session::{
        self,
        codec::{
            Codec as _, Progress, Run,
            mode,
        },
        response::{self, flow, work},
        turns,
    },
};

pub(in crate::client::session::app) struct Parser<
    'a,
    'connection,
    'w,
    'd: 'w,
    ID: Identity,
    N: session::Parser<'d, ID>,
    W: wire::Spec + 'd,
> {
    pub(super) owner: &'a mut N,
    pub(super) budget: &'a resident::Budget<'d>,
    ingress: &'a mut session::Ingress<'w, 'd, ID, N, W>,
    pub(super) context: &'a mut turns::Context<'connection, 'd, N::ConnState, N::Send, ID>,
}

impl<'a, 'connection, 'w, 'd: 'w, ID: Identity, N: session::Parser<'d, ID>, W: wire::Spec + 'd>
    Parser<'a, 'connection, 'w, 'd, ID, N, W>
{
    pub(in crate::client::session::app) const fn new(
        owner: &'a mut N,
        ingress: &'a mut session::Ingress<'w, 'd, ID, N, W>,
        budget: &'a resident::Budget<'d>,
        context: &'a mut turns::Context<'connection, 'd, N::ConnState, N::Send, ID>,
    ) -> Self {
        Self {
            owner,
            budget,
            ingress,
            context,
        }
    }

    pub(super) fn is_closing(&self) -> bool {
        !self.context.close_status().is_receiving()
    }

    pub(super) fn discard(&mut self) {
        self.ingress.discard(self.owner.codec());
    }

    pub(in crate::client::session::app) fn finish<'turn>(
        self,
        state: &mut <N::Response as response::Plan>::Flow,
        mut work: app::Work<'turn, 'd>,
    ) -> Run {
        if !work::Admission::admit(&mut work) {
            state.record(true, flow::Record::Ready);
            return Run::Yield;
        }
        self.owner.decode_eof(self.ingress, self.budget, state, &mut work, self.context)
    }

    pub(super) fn step<A: work::Admission>(
        &mut self,
        state: &mut <N::Response as response::Plan>::Flow,
        eof: bool,
        work: &mut A,
    ) -> ControlFlow<Run> {
        if self.is_closing() {
            state.record(eof, flow::Record::Done);
            return ControlFlow::Break(Run::Complete);
        }
        let mode = match self.owner.mode(self.context.conn_id, self.context.state) {
            session::ReceiveMode::Framed => mode::Active::Framed,
            session::ReceiveMode::Duplex => mode::Active::Duplex,
            session::ReceiveMode::Paused => {
                state.record(eof, flow::Record::Blocked);
                return ControlFlow::Break(Run::Blocked);
            }
        };
        match self.ingress.prepare(mode) {
            Ok(true) => {}
            Ok(false) => {
                state.record(eof, flow::Record::Done);
                return ControlFlow::Break(Run::Complete);
            }
            Err(error) => {
                return ControlFlow::Break(self.stalled(state, eof, error));
            }
        }
        if !work.admit() {
            state.record(eof, flow::Record::Ready);
            return ControlFlow::Break(Run::Yield);
        }
        let next = match mode {
            mode::Active::Framed => self.owner.decode(
                self.context.conn_id,
                self.ingress,
                self.budget,
                self.context,
            ).0,
            mode::Active::Duplex => {
                let (storage, scan) = &mut self.ingress.input;
                let next = self.owner.duplex(
                    N::Codec::edit(storage).0,
                    self.budget,
                    self.context,
                );
                self.owner.codec().restart(storage, scan).0.direct();
                match next {
                    session::Duplex::Consumed => {
                        Progress::Item(response::Outcome::committed())
                    }
                    session::Duplex::Blocked => Progress::Blocked,
                    session::Duplex::Failed(error) => {
                        state.record(eof, flow::Record::Done);
                        return ControlFlow::Break(Run::Failed(Failure::Input(error)));
                    }
                    session::Duplex::Close => {
                        state.record(eof, flow::Record::Done);
                        return ControlFlow::Break(Run::Close);
                    }
                }
            }
        };
        let (delivery, end) = match next {
            Progress::More { advanced, target } => {
                state.record(eof, flow::Record::Done);
                return match self.ingress.preserve(target) {
                    Ok(more) if advanced || more => ControlFlow::Continue(()),
                    Ok(_) => ControlFlow::Break(Run::Complete),
                    Err(error) => ControlFlow::Break(self.stalled(state, eof, error)),
                };
            }
            Progress::AwaitEof { retained } => {
                state.record(eof, flow::Record::Done);
                // Completion keeps the stage but discards any incoming tail.
                return ControlFlow::Break(
                    match self.ingress.preserve(Some(retained)) {
                        Ok(false) => Run::Complete,
                        Ok(true) => Run::Failed(Failure::ParseCapacity),
                        Err(error) => self.stalled(state, eof, error),
                    },
                );
            }
            Progress::CapacityExhausted => {
                state.record(eof, flow::Record::Done);
                return ControlFlow::Break(Run::Failed(Failure::ParseCapacity));
            }
            Progress::Blocked | Progress::RetryInput => {
                state.record(eof, flow::Record::Blocked);
                return ControlFlow::Break(Run::Blocked);
            }
            Progress::Rejected(delivery) => (delivery, flow::End::Close),
            Progress::Item(delivery) => (delivery, flow::End::Continue),
        };
        N::Response::apply(state, self.owner, delivery, work, self.context, eof, end).step()
    }

    fn stalled(
        &mut self,
        state: &mut <N::Response as response::Plan>::Flow,
        eof: bool,
        error: Failure,
    ) -> Run {
        if matches!(
            self.owner.stalled(&error, self.context),
            session::Blocking::Registered
        ) {
            state.record(eof, flow::Record::Blocked);
            Run::Blocked
        } else {
            state.record(eof, flow::Record::Done);
            if self.is_closing() {
                Run::Close
            } else {
                Run::Failed(error)
            }
        }
    }
}
