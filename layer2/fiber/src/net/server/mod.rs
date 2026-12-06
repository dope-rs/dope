use crate::core::driver;
use crate::core::driver::schedule::app;
use crate::manifold::app::creation;
use crate::manifold::app::env;
use crate::manifold::app::receive;
use crate::manifold::app::receive::Failure;
use crate::manifold::network::listener;
use crate::manifold::network::listener::conn;
use crate::manifold::network::listener::handler;
use crate::manifold::timing;
use crate::net::port::active::Activation;
use crate::net::port::table::Table;
use crate::net::server::requests::apply;
use crate::wait;
use dope::core::dope_sys::io::reactor::event::Kind;
use dope::core::dope_sys::io::reactor::event::Report;
use dope::core::driver::life;
use dope::core::driver::life::finish::Finish;
use dope::core::driver::route;
use dope::core::driver::route::Identity;
use dope::core::driver::route::KeyTag;
use dope::core::driver::route::kind;
use dope::core::driver::schedule;
use dope::core::driver::settings;
use dope::core::executor;
use dope::core::io::event::Dispatch;
use dope::manifold::app::{Maintain, Park};
use dope::manifold::network::conn::egress::exec::Fallible;
use dope::manifold::network::conn::pool::change;
use dope::manifold::network::wire;
use dope::manifold::network::wire::open;
use dope::manifold::network::wire::receive::Chunk;
use dope::manifold::network::wire::terminal;
use dope::net;
use dope::runtime::random;
use o3::buffer::resident;
use o3::buffer::storage;
use o3::depot::queue::indexed::fifo::store;
use std::ops;
use std::ops::ControlFlow;
use std::pin;
pub mod accept;
mod config;
mod queue;
mod requests;

pub use config::Config;
pub(super) use queue::Queue;
mod plan;

pub use plan::Plan;

type Inner<'watch, 'scope, 'w, 'd, ID, T, W, F> = listener::Listener<
    'watch,
    'w,
    'd,
    ID,
    Queue<'scope, 'w, 'd, W, F, ID>,
    env::Bundle<T, W, timing::Balanced>,
>;

pub struct ListenerPort<'w, 'd: 'w, W: wire::Spec + 'w, ID: Identity = KeyTag<0>> {
    connections: Table<'d, Chunk<'w, 'd, W>, terminal::Error<'w, W>, conn::Id<'d, ID>>,
    accepts: store::Store<conn::Id<'d, ID>, (), 1, ()>,
    waiters: wait::Queue<'d>,
}

impl<'w, 'd: 'w, W: wire::Spec + 'w, ID: Identity> ListenerPort<'w, 'd, W, ID> {
    fn progress(&self, watch: &listener::Watch<'d>) -> ops::ControlFlow<()> {
        if self.waiters.len() != wait::Length::ZERO
            && (watch.error().is_some() || !self.accepts.queue::<0>().is_empty())
        {
            return ops::ControlFlow::Break(());
        }
        self.connections.progress()
    }

    fn activate(&self, id: conn::Id<'d, ID>, work: app::Work<'_, 'd>) -> receive::Outcome {
        let slot = match self.accepts.try_entry(id.index().into_usize()) {
            Ok(slot) => slot,
            Err(cause) => return receive::Outcome::Failed(Failure::Accept(cause)),
        };
        if self.waiters.wake_one(work) == wait::WakeStatus::Pending {
            return receive::Outcome::Failed(Failure::Contract);
        }
        if self.connections.defer(id) == Activation::Rejected {
            return receive::Outcome::Failed(Failure::Contract);
        }
        slot.push::<0>(id);
        receive::Outcome::Continue
    }
}

#[pin_project::pin_project(!Unpin)]
pub struct Listener<
    'watch,
    'scope,
    'w,
    'd: 'w,
    ID: Identity,
    T: net::Transport,
    W: wire::Spec + 'd,
    F: FnMut(open::Error<'w, W>),
> {
    #[pin]
    inner: Inner<'watch, 'scope, 'w, 'd, ID, T, W, F>,
    port: &'scope ListenerPort<'w, 'd, W, ID>,
}

impl<
    'watch,
    'scope,
    'w,
    'd: 'scope + 'w,
    ID: Identity,
    T: net::Transport,
    W: wire::Spec + 'd,
    F: FnMut(open::Error<'w, W>),
> Listener<'watch, 'scope, 'w, 'd, ID, T, W, F>
where
    Queue<'scope, 'w, 'd, W, F, ID>: handler::Application<
            'w,
            'd,
            ID,
            Wire = W,
            Egress = storage::Shared<resident::State<'d>>,
            EgressTag = (),
            EgressMode = Fallible,
        >,
{
    pub fn adopt<R>(
        port: &'scope ListenerPort<'w, 'd, W, ID>,
        config: Config<T, R>,
        failed: F,
        hash: random::HashState<'d>,
        watch: &'watch listener::Watch<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, creation::Error>
    where
        T: net::Listen,
        R: change::Prepare<'w, 'd, ID, W>,
    {
        let prepared = config
            .prepare::<W, ID>(port.connections.capacity())
            .prepare(hash, driver)?;
        let inner = prepared.build(Queue::<W, F, ID> { port, failed }, watch, driver)?;
        Ok(Self { inner, port })
    }

    pub fn handle<'a>(&self) -> Handle<'a, 'w, 'd, W, ID>
    where
        'watch: 'a,
        'scope: 'a,
    {
        Handle {
            port: self.port,
            watch: self.inner.watch(),
        }
    }
}

pub struct Handle<'scope, 'w, 'd: 'w, W: wire::Spec, ID: Identity = KeyTag<0>> {
    port: &'scope ListenerPort<'w, 'd, W, ID>,
    watch: &'scope listener::Watch<'d>,
}

impl<W: wire::Spec, ID: Identity> Copy for Handle<'_, '_, '_, W, ID> {}

impl<W: wire::Spec, ID: Identity> Clone for Handle<'_, '_, '_, W, ID> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'scope, 'w, 'd: 'w, W: wire::Spec, ID: Identity> Handle<'scope, 'w, 'd, W, ID> {
    pub fn accept(self) -> accept::Accept<'scope, 'w, 'd, W, ID> {
        accept::Accept::new(self)
    }
}

impl<
    'watch,
    'scope,
    'w,
    'd: 'w,
    ID: Identity,
    T: net::Transport,
    W: wire::Spec + 'd,
    F: FnMut(open::Error<'w, W>),
> executor::raw::Layout<'d> for Listener<'watch, 'scope, 'w, 'd, ID, T, W, F>
{
    type Scope = <Inner<'watch, 'scope, 'w, 'd, ID, T, W, F> as executor::raw::Layout<'d>>::Scope;
    type ParkPlan = ();
}

// SAFETY: Listener forwards the complete lifecycle to the pinned inner owner.
unsafe impl<
    'watch,
    'scope,
    'w,
    'd: 'w,
    ID: Identity,
    T: net::Transport,
    W: wire::Spec + 'd,
    F: FnMut(open::Error<'w, W>),
> executor::raw::App<'d> for Listener<'watch, 'scope, 'w, 'd, ID, T, W, F>
where
    Inner<'watch, 'scope, 'w, 'd, ID, T, W, F>: executor::raw::App<'d>,
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    unsafe fn park<'app, 'driver, 'turn>(
        mut app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        let port = app.as_ref().get_ref().port;
        port.connections.park(Park {
            work: turn.app(),
            regions: driver.context().regions_mut(),
        });
        loop {
            let Some(lease) = turn.reborrow().maint().lease() else {
                break;
            };
            let Some((conn, request)) = port.connections.pop_deferred() else {
                break;
            };
            let () = lease.into_parts().1;
            apply(
                app.as_mut().project().inner,
                conn,
                Some(request),
                turn.reborrow(),
                &mut *driver,
            );
        }
        // SAFETY: the inner projection retains this installed owner's authority.
        unsafe {
            executor::raw::App::park(app.as_mut().project().inner, turn.reborrow(), &mut *driver)
        };
        if app.as_ref().get_ref().inner.watch().error().is_some() {
            let _ = port.waiters.wake(turn.app());
        } else if !port.accepts.queue::<0>().is_empty() {
            let _ = port.waiters.wake_one(turn.app());
        }
    }

    fn shutdown(
        mut app: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        app.port.connections.shutdown();
        executor::raw::App::shutdown(app.as_mut().project().inner, turn, driver);
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        finish: &mut Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        executor::raw::App::finish(app.project().inner, install, finish);
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        mut app: pin::Pin<&'app mut Self>,
        target: route::Erased<'d, kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        let target = driver
            .context()
            .driver_ref()
            .targets::<ID>()
            .bind(target.slot(), target.epoch());
        let port = app.as_ref().get_ref().port;
        let inner = app.as_mut().project().inner;
        let Some(conn) = inner.as_ref().get_ref().id(target) else {
            return ControlFlow::Break(());
        };
        let request = port.connections.requests(conn);
        apply(inner, conn, request, turn, driver);
        ControlFlow::Break(())
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let own = app.port.progress(app.inner.watch());
        let listener = executor::raw::App::progress::<STOP>(
            app.project_ref().inner,
            view,
            if own.is_continue() { state } else { None },
        );
        own?;
        listener
    }

    /// Retains successful completions until their waiter wake has application credit.
    fn dispatch<'event>(
        mut owner: pin::Pin<&mut Self>,
        done: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ops::ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let kind = done.as_ref();
        if matches!(kind, Kind::Accept(_) | Kind::Tuning(_))
            && turn.app().remaining() == 0
            && match kind {
                Kind::Accept(done) => done.data().is_ok(),
                Kind::Tuning(done) => done.outcome().is_ok(),
                _ => false,
            }
        {
            return ops::ControlFlow::Break(done);
        }
        executor::raw::App::dispatch(owner.as_mut().project().inner, done, turn, driver)
    }
}
