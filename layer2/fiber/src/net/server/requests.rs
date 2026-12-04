use crate::core::driver::life;
use crate::core::driver::schedule;
use crate::core::executor;
use crate::manifold::network::listener::conn;
use crate::net::error;
use crate::net::port::entry;
use crate::net::server::Inner;
use dope::core::dope_sys::io::reactor::event::Report;
use dope::core::driver::route::Identity;
use dope::manifold::network::wire;
use dope::manifold::network::wire::open;
use dope::manifold::network::wire::terminal;
use dope::net;
use std::pin;
pub(super) fn apply<
    'watch,
    'scope,
    'w,
    'd: 'w,
    ID: Identity,
    T: net::Transport,
    W: wire::Spec + 'd,
    F: FnMut(open::Error<'w, W>),
>(
    inner: pin::Pin<&mut Inner<'watch, 'scope, 'w, 'd, ID, T, W, F>>,
    conn: conn::Id<'d, ID>,
    request: Option<&entry::Entry<'d, terminal::Error<'w, W>, conn::Id<'d, ID>>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    Inner<'watch, 'scope, 'w, 'd, ID, T, W, F>: executor::raw::App<'d>,
{
    if let Some(entry) = request {
        let request = entry.requests.state.replace(entry::Request::Idle);
        let close = entry.requests.close.take();
        match request {
            entry::Request::Staged(bytes) | entry::Request::Queued(bytes) => {
                entry.requests.state.set(entry::Request::Inflight);
                if let Err(rejected) =
                    inner
                        .as_ref()
                        .get_ref()
                        .mark_send(driver.context().region_token(), conn, bytes)
                {
                    entry
                        .requests
                        .state
                        .set(entry::Request::Failed(error::Write::Rejected(rejected)));
                    entry.state.send.wake_once();
                }
            }
            request => entry.requests.state.set(request),
        }
        if close {
            inner.as_ref().get_ref().close(conn);
        }
    }
    // SAFETY: the caller retains the installed inner owner for this exact target.
    let _ = unsafe {
        executor::raw::App::activate(inner, conn.target().dispatch().erase_route(), turn, driver)
    };
}
