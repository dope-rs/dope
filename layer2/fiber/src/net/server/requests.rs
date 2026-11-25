use std::pin;

use dope::core::driver::route::Identity;
use dope::net;
use dope::manifold::network::connection::pool::recv::input;
use dope::manifold::network::wire::{open, terminal};

use crate::{
    core::driver::schedule,
    manifold::{
        app::dispatch,
        network::listener::{conn, handler},
    },
    net::{error, port::entry, server::{Inner, Queue}},
};

pub(super) fn apply<
    'watch,
    'scope,
    'w,
    'd: 'w,
    ID: Identity,
    T: net::Transport,
    W: input::Execution + 'd,
    F: FnMut(open::Error<'w, W>),
>(
    inner: pin::Pin<&mut Inner<'watch, 'scope, 'w, 'd, ID, T, W, F>>,
    conn: conn::Id<'d, ID>,
    request: Option<&entry::Entry<'d, terminal::Error<'w, W>, conn::Id<'d, ID>>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut dispatch::raw::Context<'_, 'd, dispatch::raw::Retained>,
) where
    Queue<'scope, 'w, 'd, W, F, ID>: handler::Runtime<
        'w,
        'd,
        ID,
        Wire = W,
        Egress = o3::buffer::resident::Shared<'d>,
        EgressTag = (),
        EgressMode = dope::manifold::network::connection::egress::exec::Fallible,
    >,
{
    if let Some(entry) = request {
        let request = entry.requests.state.replace(entry::Request::Idle);
        let close = entry.requests.close.take();
        match request {
            entry::Request::Staged(bytes) | entry::Request::Queued(bytes) => {
                entry.requests.state.set(entry::Request::Inflight);
                if let Err(rejected) = inner.as_ref().get_ref()
                    .mark_send(driver.region_token(), conn, bytes)
                {
                    entry.requests.state.set(
                        entry::Request::Failed(error::Write::Rejected(rejected)),
                    );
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
    unsafe { dispatch::raw::Activate::activate(inner, conn.target(), turn, driver) };
}
