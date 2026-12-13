use crate::{
    client::{self, protocol},
    conn::{self, id, wire::path::local::routes},
    errors,
    runtime::mux::{auth, router},
};
use std::{pin, time};

mod app;
mod life;
pub(in crate::client) use life::{Endpoint, Store};

pub(super) fn drain<'d, const ID: u8, P, B, A>(
    mut bridge: pin::Pin<&mut client::Bridge<'d, ID, P, B>>,
    state: &mut router::State<'d, A, (), ID, P::Receive>,
    now: time::Instant,
    budget: usize,
) where
    P: protocol::Protocol<'d>,
    B: client::Backoff,
    A: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
{
    let mut left = bridge.as_mut().drain_close(budget);
    while left != 0 {
        let Some(handle) = bridge.as_mut().connect() else {
            break;
        };
        left -= 1;
        let (index, slot) = match state.select(handle) {
            Ok(row) => row,
            Err(errors::Access::Closed) => continue,
            Err(cause @ errors::Access::InvalidHandle) => {
                bridge
                    .as_mut()
                    .table_mut()
                    .fail(protocol::Failure::Access(cause));
                break;
            }
        };
        slot.flags.notification = routes::Notification::Ready;
        slot.conn.mark(conn::Effects::NOTIFY);
        state.table.settle(&mut state.binding, index, now, None);
    }
}
