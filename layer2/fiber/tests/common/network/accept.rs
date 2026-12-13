use dope::core::Errno;
use dope::core::dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{Reclaimed, Report},
};
use dope::core::io::event::Kind;
use o3::{base::num::Epoch, depot::arena::slab::external};
use std::{
    cell::Cell,
    net::{SocketAddr, TcpListener},
    pin::Pin,
    task::Poll,
};

use dope::core::driver::{
    self,
    schedule::{app::Work, ready::node::owner},
};
use dope::core::executor::root;
use dope::core::io::{
    event::net::accept::Failure,
    fd::handles,
    socket::{self, install::Install, option::Set},
};
use dope::manifold::network::wire::Identity;
use dope::net;
use dope::net::tcp::Tcp;
use dope_fiber::net::server::{self, accept::Accept};
use dope_fiber::task::{
    Fiber, context::wake::RootWaker, storage::Scope, storage::fixed::Id,
    storage::fixed::schedule::Pool, storage::fixed::schedule::queue,
    storage::fixed::schedule::result::Selection,
};
use dope_test::{
    harness::{peer, scenario},
    setup::support::Drain as _,
    turn::replay::Direct,
};
use o3::base::Either;

use crate::common::storage::policies::owner::Tasks;

pub struct Native;

#[derive(Default)]
pub struct NativeReport {
    pub cause: Cell<Option<Failure>>,
    pub count: Cell<usize>,
}

impl Report for &NativeReport {
    type Event = crate::common::Reported;

    fn report(&mut self, event: crate::common::Reported) {
        self.count.set(self.count.get() + 1);
        if let Reclaimed::AcceptRoute {
            cause,
            flow: Flow::Last,
            ..
        } = event
        {
            self.cause.set(Some(cause));
        }
    }
}

impl net::Transport for Native {
    type Addr = SocketAddr;
    type Prepared = socket::Inet;
    type StreamConfig = <Tcp as net::Transport>::StreamConfig;

    fn options(config: Self::StreamConfig) -> Set {
        <Tcp as net::Transport>::options(config)
    }
}

impl net::Listen for Native {
    type ListenerConfig = <Tcp as net::Listen>::ListenerConfig;
    type BoundListener = TcpListener;

    fn bind<'d>(
        driver: &mut driver::Local<'d>,
        addr: &SocketAddr,
        cap: socket::Backlog,
        config: &Self::ListenerConfig,
        options: &mut Set,
    ) -> Result<(handles::Descriptor<'d>, SocketAddr), net::BindingError> {
        <Tcp as net::Listen>::bind(driver, addr, cap, config, options)
    }

    fn adopt<'d>(
        driver: &mut driver::Local<'d>,
        bound: TcpListener,
    ) -> Result<(handles::Descriptor<'d>, SocketAddr), net::BindingError> {
        Install::adopt_stream(&mut *driver, bound.into()).map_err(net::BindingError::Bootstrap)
    }
}

#[derive(Default)]
pub struct Probe<'a> {
    pub seen: Cell<u8>,
    pub failure: Cell<Option<Error>>,
    pub accepted: Option<&'a Cell<bool>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Accept,
    Tuning,
    Rejected(Errno),
}

impl<'d> Direct<'d> for &Probe<'_> {
    type Mark = (u8, Option<bool>, Option<Errno>);

    fn select(&self, event: &Kind<'d>, work: Work<'_, 'd>) -> Self::Mark {
        let (bit, deferred, rejected) = match event {
            Kind::Accept(done) => (1, done.data().is_ok(), None),
            Kind::Tuning(done) => {
                let rejected = done.outcome().err();
                (2, rejected.is_none(), rejected)
            }
            _ => return (0, None, None),
        };
        let seen = self.seen.get();
        let first = seen & bit == 0;
        if first {
            self.seen.set(seen | bit);
            work.drain_count();
        }
        (bit, first.then_some(deferred), rejected)
    }

    fn applied(&self, (bit, expected, rejected): Self::Mark, deferred: bool) {
        if self.failure.get().is_none() {
            if let Some(expected) = expected
                && deferred != expected
            {
                self.failure.set(Some(if bit == 1 {
                    Error::Accept
                } else {
                    Error::Tuning
                }));
            } else if let Some(error) = rejected {
                self.failure.set(Some(Error::Rejected(error)));
            }
        }
        if bit == 1
            && expected.is_none()
            && !deferred
            && let Some(accepted) = self.accepted
        {
            accepted.set(true);
        }
    }
}

type Accepts<'a, 'w, 'd> = Pool<'d, Accept<'a, 'w, 'd, Identity>, (), bool, Tasks>;

pub struct CancelFirst<'s, 'a, 'w, 'd: 'w> {
    pub tasks: Scope<'s, Pin<&'s mut Accepts<'a, 'w, 'd>>>,
    pub owner: owner::Owner<Tasks>,
    pub handle: server::Handle<'a, 'w, 'd, Identity>,
    pub accepted: &'a Cell<bool>,
    pub addr: SocketAddr,
    pub peer: Option<peer::Stream<'a>>,
    pub first: Option<Id<'s, 'd, (), external::Key<Epoch>>>,
}

impl<'a, 'w, 'd> root::Root<'d> for CancelFirst<'_, 'a, 'w, 'd> {
    type Output = Result<
        (
            <Accept<'a, 'w, 'd, Identity> as Fiber<'d>>::Output,
            Option<peer::Stream<'a>>,
        ),
        Either<queue::Error<Tasks>, peer::Error>,
    >;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, target, work, driver) = context.into_parts();
        let this = this.get_mut();
        if this.accepted.get()
            && let Some(first) = this.first.take()
        {
            assert_eq!(
                this.tasks.entry(&first).map(|task| task.discard()),
                Some(false)
            );
        }
        let fresh = this.peer.is_none();
        if fresh {
            let parent = RootWaker::from(target);
            for target in [false, true] {
                let id = this
                    .tasks
                    .try_admit(this.owner, parent)
                    .map_err(Either::Left)?
                    .insert((this.handle.accept(), target));
                if !target {
                    this.first = Some(id);
                }
            }
        }
        let mut pending = 0;
        loop {
            let outcome = match this
                .tasks
                .as_mut()
                .select(owner::Scope::Exact(this.owner), work)
            {
                Selection::Ready(item) => item.poll(driver),
                Selection::Idle | Selection::Yielded => break,
            };
            this.tasks.try_wake(owner::Scope::Exact(this.owner));
            match outcome {
                (target, Poll::Pending) => {
                    pending |= 1 << u8::from(target);
                }
                (target, Poll::Ready(output)) => {
                    assert!(target, "only the surviving accept may complete");
                    return Poll::Ready(Ok((output, this.peer.take())));
                }
            }
        }
        if fresh {
            assert_eq!(pending, 3, "both accepts must be pending before connecting");
            this.peer = Some(
                peer::Peer::at(this.addr)
                    .try_read(scenario::TIMEOUT)
                    .map_err(Either::Right)?,
            );
        }
        Poll::Pending
    }
}
