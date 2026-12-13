use dope::manifold::client::app::SendEvents;
use dope::manifold::network::conn::egress::metadata::Queue;
use std::{cell::Cell, num::NonZero};

use dope::core::driver::route::KeyTag;
use dope::core::{Errno, driver};
use dope::manifold::app::receive::{self, limits::Retention};
use dope::manifold::client::app::{self, connect, failure, request, resume};
use dope::manifold::client::attempt::queue::mailbox::{self, Domain};
use dope::manifold::client::{attempt, close, conn, conn::open};
use dope::manifold::network::conn::egress;
use dope::manifold::network::wire::{Identity, receive::Chunk};
use dope::net::tcp::Tcp;
use dope_fiber::reply::{
    layout,
    recv::{Accepted, attach},
    store::{self, Arena, LaneIndex},
    usage::Usage,
};
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::buffer::storage::provided;
use o3::{alloc, base::cell::region, buffer::storage::Shared, mem::slot};

use crate::common::{Path, storage::replies::support};

#[derive(Debug)]
pub enum Error<'d> {
    Connect(attempt::ConnectFault),
    Exhausted(open::Exhaustion),
    Receive(Errno),
    Layout(layout::Error),
    Storage(alloc::Error),
    Register(attach::Error),
    Settle(mailbox::Error<'d>),
    Duplicate,
    Input,
    Send,
}

pub struct Session<'a, 'd> {
    pub connected: &'a Gate,
    pub pending: &'a Cell<Option<region::Seed<'d, Path, ((),)>>>,
    pub errors: &'a Trace<Error<'d>, 4>,
}

type Source<'d> = Domain<'d, Tcp, (), ()>;
type Ticket<'a, 'd, 's> = attempt::Completion<'a, 'd, KeyTag<0>, &'s Source<'d>>;

impl<'d> Session<'_, 'd> {
    fn settle(&self, key: &Ticket<'_, 'd, '_>) {
        match key.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) => {}
            Err((cause, ())) => self.errors.record(Error::Settle(cause)),
        }
    }
}

impl<'d> SendEvents<'d, Shared, KeyTag<0>> for &mut Session<'_, 'd> {
    fn sent(
        self,
        _: conn::Id<'d, KeyTag<0>>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.errors.record(Error::Send);
    }

    fn cancel(self, _: slot::Occupied<'_, Shared>, _: &mut region::Token<region::Identity<'d, 1>>) {
        self.errors.record(Error::Send);
    }
}

impl<'w, 'd: 'w> app::Application<'w, 'd, Identity> for Session<'_, 'd> {
    type ConnState = ();
    type Continuation = resume::Complete;
    type Connect = connect::Full;
    type Failure = failure::Observed;
    type Send = Shared;
    type Requests = request::Disabled;

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send>> {
        Some(self)
    }

    fn io_fail(
        &mut self,
        error: Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) {
        self.errors.record(Error::Receive(error));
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
}

impl<'w, 'd: 'w> app::Owned<'w, 'd, Identity> for Session<'_, 'd> {
    const RETENTION: Retention = Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: Chunk<'w, 'd, Identity, provided::raw::Open>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        self.errors.record(Error::Input);
        Err(receive::Failure::Contract)
    }
}

fn try_lane<'d, P, N>(
    index: LaneIndex,
    lanes: usize,
    seed: region::Seed<'d, P, N>,
    driver: &mut driver::Local<'d>,
) -> Result<(), Error<'d>> {
    let (token, issue) = driver.regions_mut();
    let layout = support::layout(lanes, lanes, [[lanes; 3], [1; 3]]).map_err(Error::Layout)?;
    let arena = Arena::<(), Usage, (), (), false, 1, P>::try_new(layout, issue, seed)
        .map_err(Error::Storage)?;
    match arena.try_lane(index) {
        Err(error) => {
            assert_eq!(lanes, 1);
            assert_eq!(
                error,
                store::Error::Lane {
                    index: LaneIndex::new::<1>(),
                    capacity: NonZero::<u32>::MIN,
                }
            );
        }
        Ok(lane) => {
            assert_eq!(lanes, 2);
            lane.activate();
            let response = lane
                .try_register(token, issue, [Accepted::Payload], ((), None))
                .map_err(Error::Register)?;
            assert_eq!(lane.depth(token).get(), 1);
            assert_eq!(
                arena
                    .try_lane(LaneIndex::ZERO)
                    .map(|first| first.depth(token).get()),
                Ok(0)
            );
            response.retire();
        }
    }
    Ok(())
}

impl<'source, 'w, 'd: 'w> app::Connected<'w, 'd, Identity, KeyTag<0>, &'source Source<'d>>
    for Session<'_, 'd>
{
    fn connect(
        &mut self,
        opened: conn::Activation<'_, 'd, KeyTag<0>, &'source Source<'d>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Shared>,
        driver: &mut driver::Local<'d>,
    ) {
        let (key, _, lifetime, _) = opened.into_parts();
        let conn = lifetime.connection();
        if conn.index().into_usize() == 1 {
            if let Some(seed) = self.pending.take() {
                let index = LaneIndex::from_conn(conn.lane());
                let (one, two) = seed.split();
                for result in [
                    try_lane(index, 1, one, driver),
                    try_lane(index, 2, two, driver),
                ] {
                    if let Err(cause) = result {
                        self.errors.record(cause);
                    }
                }
            } else {
                self.errors.record(Error::Duplicate);
            }
        }
        self.connected.hit();
        self.settle(&key);
    }
}

impl<'source, 'w, 'd: 'w> app::Exhausted<'w, 'd, Identity, KeyTag<0>, &'source Source<'d>>
    for Session<'_, 'd>
{
    fn exhaust(
        &mut self,
        key: Ticket<'_, 'd, 'source>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.errors.record(Error::Exhausted(cause));
        self.settle(&key);
    }
}

impl<'source, 'w, 'd: 'w> app::Failed<'w, 'd, Identity, KeyTag<0>, &'source Source<'d>>
    for Session<'_, 'd>
{
    fn failed(
        &mut self,
        key: Ticket<'_, 'd, 'source>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.errors.record(Error::Connect(cause));
        self.settle(&key);
    }
}
