use crate::common::manifold::client::side::driver::{Driver, Scenario, Step};
use dope_core::dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{self, Reclaimed},
};
use dope_core::io::event::Dispatch;
use std::{
    cell::Cell,
    marker::PhantomData,
    mem::MaybeUninit,
    net::{SocketAddr, TcpListener},
    ops::ControlFlow,
    option::IntoIter,
};

use dope_core::{
    driver::{
        self,
        receive::Target,
        route::{self, KeyTag},
        schedule::ready,
    },
    executor,
    io::event::{Entry, Kind},
    io::{
        event::{Selected, net::accept},
        fd::handles::Descriptor,
        socket::{self, install::Install, option::Set},
    },
};
use dope_manifold::{
    app::receive::Outcome,
    network::{
        listener::{
            Listener,
            conn::{self, write, write::error::Admission},
            handler::events::End,
            topology::Spec,
        },
        wire::{
            self,
            receive::{self, discard, eof, mode, publish, reserve},
            terminal::{Both, Error},
        },
    },
};
use dope_net::tcp::Tcp;
use dope_test::{
    harness::signals::{Gate, LocalGateRef, Progress as _},
    reclaim::Reports,
};
use o3::{
    base::Either,
    buffer::write::{Sink as _, consume},
    depot::capacity,
    mem::slot,
};

pub mod coupled;
pub mod defer;
pub mod egress;
pub mod pipeline;
pub mod probes;
pub mod terminal;
pub mod trace;

fn try_reply<'d, X: conn::Spec<'d>>(
    conn: &mut conn::Ctx<'_, '_, 'd, X>,
    driver: &mut driver::Local<'d>,
    bytes: &[u8],
    end: write::End,
) -> Result<(), Either<Admission, consume::Error>> {
    let mut backing = MaybeUninit::uninit();
    let mut output = write::Turn::try_prefix(conn, driver, &mut backing).map_err(Either::Left)?;
    output
        .get_mut()
        .header()
        .write_slice(bytes)
        .map_err(Either::Right)?;
    drop(write::Turn::finish(output, end));
    Ok(())
}

fn awaken(target: ready::Target<'_>) -> Outcome {
    target.wake();
    Outcome::Continue
}

fn observe_end<ID: route::Identity>(end: End<'_, '_, ID>, closed: &Gate, retired: Option<&Gate>) {
    match end {
        End::Closing { .. } => closed.hit(),
        End::Retired(_) => {
            if let Some(gate) = retired {
                gate.hit();
            }
        }
    }
}

pub struct RawReceive<R, C>(PhantomData<(R, C)>);

impl<W, R, C> receive::Policy<W> for RawReceive<R, C>
where
    W: wire::Spec<Receive = Self>,
    R: reserve::Kind<W>,
    C: mode::Credit + discard::Policy,
{
    type Batch<'input>
        = IntoIter<&'input [u8]>
    where
        W: 'input;
    type Cursor<'w, 'd>
        = crate::common::Shared<'d>
    where
        W: 'w,
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, W, crate::common::Open, mode::Disabled>
    where
        W: 'w,
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = R;
    type Credit = C;
    type Discard = C;
    type Publication = publish::Raw;

    fn process<'a, 'input, 'w, 'd, ID: route::Identity + 'w>(
        _: R::Transaction<'a, 'w, 'd, ID>,
        bytes: &'input mut [u8],
        _: Both<'_, 'd, Error<'w, W>, impl Target<'d>>,
    ) -> Self::Batch<'input>
    where
        W: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        Some(&*bytes).into_iter()
    }

    fn read_lease<'a, 'w, 'd, ID: route::Identity + 'w>(
        _: R::Transaction<'a, 'w, 'd, ID>,
        bytes: crate::common::Received<'d>,
        _: Both<'_, 'd, Error<'w, W>, impl Target<'d>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        W: 'w,
        'd: 'w,
        'w: 'a,
    {
        Some(bytes.into())
    }
}

#[derive(Default)]
pub struct Trace {
    pub(crate) accepts: usize,
    pub(crate) tuned: Option<capacity::Count>,
}

type Retained<'d> = Cell<Option<(Flow, Result<Descriptor<'d>, accept::Failure>)>>;
type Event<'e, 'd> = Dispatch<'e, 'd, PhantomData<KeyTag<0>>>;
type Server<'w, 'd, P> = Listener<'w, 'd, 'd, P>;

pub enum CancelAt<'a, 'd> {
    Tuning(&'a mut Trace, LocalGateRef<'a>),
    Send(&'a mut Option<(capacity::Count, usize)>),
    Retain(Retained<'d>, LocalGateRef<'a>),
}

impl CancelAt<'_, '_> {
    pub fn install<M>(self, inner: M) -> Driver<M, Self> {
        Driver { inner, state: self }
    }
}

impl<'w, 'd, P: Spec<'d, 'd, Id = KeyTag<0>>> Scenario<'d, Server<'w, 'd, P>> for CancelAt<'_, 'd>
where
    Server<'w, 'd, P>: executor::raw::App<'d, Scope = PhantomData<KeyTag<0>>, ParkPlan = ()>,
{
    fn dispatch<'e>(
        &mut self,
        mut step: Step<
            '_,
            '_,
            'd,
            Server<'w, 'd, P>,
            impl event::Report<Event = crate::common::Reported>,
        >,
        done: Event<'e, 'd>,
    ) -> ControlFlow<Event<'e, 'd>> {
        match (self, &*done) {
            (Self::Retain(slot, gate), _) if gate.hits() == 0 => {
                let member = match done.select() {
                    Selected::Accept(member) => member,
                    other => return step.dispatch(other.dispatch()),
                };
                let (_, flow, outcome) = Entry::accepted(member.into_slot());
                slot.set(Some((flow, outcome.map(slot::Occupied::into_inner))));
                gate.hit();
                ControlFlow::Continue(())
            }
            (Self::Tuning(trace, _), Kind::Accept(event)) => {
                let pending = event
                    .data()
                    .as_ref()
                    .ok()
                    .map(|fd| socket::raw::Endpoint::receiver(fd).target().key());
                let before = step.inspect().0.len();
                let result = step.dispatch(done);
                let (listener, driver) = step.inspect();
                if let Some(key) = pending {
                    assert_eq!(
                        driver.driver_ref().ready().try_activate(key),
                        Err(ready::Stale)
                    );
                }
                if result.is_continue() && listener.len() > before {
                    trace.accepts += 1;
                }
                result
            }
            (Self::Tuning(trace, gate), Kind::Tuning(_)) => {
                step.shutdown();
                let result = step.dispatch(done);
                trace.tuned = Some(step.inspect().0.len());
                gate.hit();
                result
            }
            (Self::Send(sent), Kind::Send(_)) => {
                let observed = (step.inspect().0.capacity(), step.turn().maint().remaining());
                assert!(sent.replace(observed).is_none());
                step.shutdown();
                step.dispatch(done)
            }
            _ => step.dispatch(done),
        }
    }
}

pub mod finish;

pub struct Exhaustion<'a> {
    pub(crate) reports: Reports<1>,
    pub(crate) failures: &'a Gate,
}

impl event::Report for Exhaustion<'_> {
    type Event = crate::common::Reported;

    fn report(&mut self, event: crate::common::Reported) {
        if matches!(&event, Reclaimed::AcceptRoute { .. }) {
            self.failures.hit();
        }
        event::Report::report(&mut self.reports, event);
    }
}

pub enum Native {
    Tcp(TcpListener),
    Unix(socket::Listener<socket::Unix>, SocketAddr),
}

impl dope_net::Transport for Native {
    type Addr = SocketAddr;
    type Prepared = socket::Inet;
    type StreamConfig = <Tcp as dope_net::Transport>::StreamConfig;

    fn options(config: Self::StreamConfig) -> Set {
        <Tcp as dope_net::Transport>::options(config)
    }
}

impl dope_net::Listen for Native {
    type ListenerConfig = <Tcp as dope_net::Listen>::ListenerConfig;
    type BoundListener = Self;

    fn bind<'d>(
        driver: &mut driver::Local<'d>,
        addr: &SocketAddr,
        cap: socket::Backlog,
        config: &Self::ListenerConfig,
        options: &mut Set,
    ) -> Result<(Descriptor<'d>, SocketAddr), dope_net::BindingError> {
        <Tcp as dope_net::Listen>::bind(driver, addr, cap, config, options)
    }

    fn adopt<'d>(
        driver: &mut driver::Local<'d>,
        bound: Self,
    ) -> Result<(Descriptor<'d>, SocketAddr), dope_net::BindingError> {
        match bound {
            Self::Tcp(fd) => Install::adopt_stream(driver, fd.into()),
            Self::Unix(fd, local) => Install::adopt_bound(driver, fd).map(|(fd, _)| (fd, local)),
        }
        .map_err(dope_net::BindingError::Bootstrap)
    }
}
