use std::{cell::Cell, num::NonZero};

use dope::core::driver;
use dope::core::driver::route::KeyTag;
use dope::core::io::socket;
use dope::manifold::app::receive;
use dope::manifold::client::attempt::queue::mailbox::Domain;
use dope::manifold::client::open as opening;
use dope::manifold::client::{app, attempt, close, conn};
use dope::manifold::network::connection::egress;
use dope::manifold::network::wire::{self, Identity};
use dope::net::tcp::Tcp;
use dope_fiber::reply::{self, recv::Accepted};
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::{base::cell::region, buffer::storage::Shared};

use super::support;

#[derive(Debug)]
pub enum Error {
    Connect(attempt::ConnectFault),
    Exhausted(opening::Exhaustion),
    Receive(dope::core::Errno),
    Input,
    Send,
}

pub struct Session<'a> {
    pub connected: &'a Gate,
    pub checked: &'a Cell<bool>,
    pub errors: &'a Trace<Error, 4>,
}

impl<'w, 'd: 'w> app::Application<'w, 'd, Identity> for Session<'_> {
    type ConnState = ();
    type Continuation = app::resume::Complete;
    type Receipt = ();
    type Connect = app::connect::Full;
    type Failure = app::failure::Observed;
    type Send = Shared;
    type Requests = app::request::Disabled;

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

    fn io_fail(
        &mut self,
        error: dope::core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: driver::schedule::ready::Target<'d>,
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

impl<'w, 'd: 'w> app::Owned<'w, 'd, Identity> for Session<'_> {
    const RETENTION: receive::limits::Retention = receive::limits::Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: wire::receive::Chunk<'w, 'd, Identity>,
        _: (),
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        self.errors.record(Error::Input);
        Err(receive::Failure::Contract)
    }
}

impl<'source, 'w, 'd: 'w>
    app::Connected<'w, 'd, Identity, KeyTag<0>, &'source Domain<'d, Tcp, (), (), KeyTag<0>>>
    for Session<'_>
{
    fn connect(
        &mut self,
        key: attempt::Completion<'_, 'd, KeyTag<0>, &'source Domain<'d, Tcp, (), (), KeyTag<0>>>,
        _: socket::Addr,
        lifetime: conn::Lifetime<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: driver::schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        driver: &mut driver::Local<'d>,
    ) {
        let conn = lifetime.connection();
        if conn.index().into_usize() == 1 {
            let token = driver.region_token();
            for lanes in [1, 2] {
                let layout =
                    support::layout(lanes, lanes, [[lanes; 3], [1; 3]]).expect("reply layout");
                let arena =
                    reply::Storage::<(), reply::usage::Usage>::try_new(layout, token.proof())
                        .expect("reply storage")
                        .try_arena::<(), ()>()
                        .expect("reply arena");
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
                        let response = lane
                            .register(token, [Accepted::Payload], ())
                            .expect("reply");
                        assert_eq!(lane.depth(token).get(), 1);
                        assert_eq!(
                            arena
                                .try_lane(reply::LaneIndex::ZERO)
                                .expect("first lane")
                                .depth(token)
                                .get(),
                            0
                        );
                        response.retire();
                    }
                }
            }
            self.checked.set(true);
        }
        self.connected.hit();
        let ((), waiter) = key.try_settle(()).expect("attempt settlement");
        if let Some(waiter) = waiter {
            waiter.wake();
        }
    }
}

impl<'source, 'w, 'd: 'w>
    app::Exhausted<'w, 'd, Identity, KeyTag<0>, &'source Domain<'d, Tcp, (), (), KeyTag<0>>>
    for Session<'_>
{
    fn exhaust(
        &mut self,
        key: attempt::Completion<'_, 'd, KeyTag<0>, &'source Domain<'d, Tcp, (), (), KeyTag<0>>>,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.errors.record(Error::Exhausted(cause));
        let ((), waiter) = key.try_settle(()).expect("attempt settlement");
        if let Some(waiter) = waiter {
            waiter.wake();
        }
    }
}

impl<'source, 'w, 'd: 'w>
    app::Failed<'w, 'd, Identity, KeyTag<0>, &'source Domain<'d, Tcp, (), (), KeyTag<0>>>
    for Session<'_>
{
    fn failed(
        &mut self,
        key: attempt::Completion<'_, 'd, KeyTag<0>, &'source Domain<'d, Tcp, (), (), KeyTag<0>>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.errors.record(Error::Connect(cause));
        let ((), waiter) = key.try_settle(()).expect("attempt settlement");
        if let Some(waiter) = waiter {
            waiter.wake();
        }
    }
}
