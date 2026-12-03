use std::{cell::Cell, num::NonZero};

use dope::core::driver::route::KeyTag;
use dope::core::driver::schedule::ready;
use dope::core::{Errno, driver};
use dope::manifold::app::receive::{self, limits::Retention};
use dope::manifold::client::app::{self, connect, failure, request, resume};
use dope::manifold::client::attempt::queue::mailbox::{self, Domain};
use dope::manifold::client::{attempt, close, conn, open};
use dope::manifold::network::conn::egress;
use dope::manifold::network::wire::{Identity, receive::Chunk};
use dope::net::tcp::Tcp;
use dope_fiber::reply::{
    self, Storage, layout,
    recv::{Accepted, attach},
    usage::Usage,
};
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::{alloc, base::cell::region, buffer::storage::Shared, mem::slot};

use crate::common::storage::replies::support;

#[derive(Debug)]
pub enum Error<'d> {
    Connect(attempt::ConnectFault),
    Exhausted(open::Exhaustion),
    Receive(Errno),
    Layout(layout::Error),
    Storage(alloc::Error),
    Register(attach::Error),
    Settle(mailbox::Error<'d>),
    Input,
    Send,
}

pub struct Session<'a, 'd> {
    pub connected: &'a Gate,
    pub checked: &'a Cell<bool>,
    pub errors: &'a Trace<Error<'d>, 4>,
}

impl<'w, 'd: 'w> app::Application<'w, 'd, Identity> for Session<'_, 'd> {
    type ConnState = ();
    type Continuation = resume::Complete;
    type Receipt = ();
    type Connect = connect::Full;
    type Failure = failure::Observed;
    type Send = Shared;
    type Requests = request::Disabled;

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
        _: slot::Occupied<'_, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.errors.record(Error::Send);
    }

    fn io_fail(
        &mut self,
        error: Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.errors.record(Error::Receive(error));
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

    fn policy(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &(),
        _: close::Reason,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> close::Policy {
        close::Policy::ImmediatePermanent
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

impl<'w, 'd: 'w> app::Owned<'w, 'd, Identity> for Session<'_, 'd> {
    const RETENTION: Retention = Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: Chunk<'w, 'd, Identity>,
        _: (),
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        self.errors.record(Error::Input);
        Err(receive::Failure::Contract)
    }
}

impl<'source, 'w, 'd: 'w>
    app::Connected<'w, 'd, Identity, KeyTag<0>, &'source Domain<'d, Tcp, (), (), KeyTag<0>>>
    for Session<'_, 'd>
{
    fn connect(
        &mut self,
        opened: conn::Activation<'_, 'd, KeyTag<0>, &'source Domain<'d, Tcp, (), (), KeyTag<0>>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        driver: &mut driver::Local<'d>,
    ) {
        let (key, _, lifetime, _) = opened.into_parts();
        let conn = lifetime.connection();
        if conn.index().into_usize() == 1 {
            let token = driver.region_token();
            for lanes in [1, 2] {
                let layout = match support::layout(lanes, lanes, [[lanes; 3], [1; 3]]) {
                    Ok(layout) => layout,
                    Err(cause) => {
                        self.errors.record(Error::Layout(cause));
                        continue;
                    }
                };
                let arena = match Storage::<(), Usage>::try_new(layout, token.proof())
                    .and_then(Storage::try_arena::<(), ()>)
                {
                    Ok(arena) => arena,
                    Err(cause) => {
                        self.errors.record(Error::Storage(cause));
                        continue;
                    }
                };
                match arena.try_lane(reply::LaneIndex::from_conn(conn.lane())) {
                    Err(error) => {
                        assert_eq!(lanes, 1);
                        assert_eq!(
                            error,
                            reply::Error::Lane {
                                index: reply::LaneIndex::new::<1>(),
                                capacity: NonZero::<u32>::MIN,
                            }
                        );
                    }
                    Ok(lane) => {
                        assert_eq!(lanes, 2);
                        lane.activate(token);
                        let response = match lane.register(token, [Accepted::Payload], ()) {
                            Ok(response) => response,
                            Err(cause) => {
                                self.errors.record(Error::Register(cause));
                                continue;
                            }
                        };
                        assert_eq!(lane.depth(token).get(), 1);
                        assert_eq!(
                            arena
                                .try_lane(reply::LaneIndex::ZERO)
                                .map(|first| first.depth(token).get()),
                            Ok(0)
                        );
                        response.retire();
                    }
                }
            }
            self.checked.set(true);
        }
        self.connected.hit();
        match key.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) => {}
            Err((cause, ())) => self.errors.record(Error::Settle(cause)),
        }
    }
}

impl<'source, 'w, 'd: 'w>
    app::Exhausted<'w, 'd, Identity, KeyTag<0>, &'source Domain<'d, Tcp, (), (), KeyTag<0>>>
    for Session<'_, 'd>
{
    fn exhaust(
        &mut self,
        key: attempt::Completion<'_, 'd, KeyTag<0>, &'source Domain<'d, Tcp, (), (), KeyTag<0>>>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.errors.record(Error::Exhausted(cause));
        match key.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) => {}
            Err((cause, ())) => self.errors.record(Error::Settle(cause)),
        }
    }
}

impl<'source, 'w, 'd: 'w>
    app::Failed<'w, 'd, Identity, KeyTag<0>, &'source Domain<'d, Tcp, (), (), KeyTag<0>>>
    for Session<'_, 'd>
{
    fn failed(
        &mut self,
        key: attempt::Completion<'_, 'd, KeyTag<0>, &'source Domain<'d, Tcp, (), (), KeyTag<0>>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.errors.record(Error::Connect(cause));
        match key.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) => {}
            Err((cause, ())) => self.errors.record(Error::Settle(cause)),
        }
    }
}
