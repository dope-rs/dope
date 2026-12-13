use common::runtime::Error;
use dope::core::executor::session;
use dope_quic::{
    conn::{id, scope::Access},
    runtime::{
        endpoint::{Bundle, Endpoint, Idle, Native, owner},
        mux::{auth, router::Set},
    },
    stream::Recv,
};
use dope_test::alloc::Tracker;
use o3::buffer::pool::borrowed::Frozen;
use std::fmt::Debug;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

mod client;
pub mod common;
mod conn;
mod endpoint;
mod packet;
mod receive;
mod runtime;
mod stream;

#[track_caller]
fn assert_live<'d, A: auth::Mode<'d, ID>, C, const ID: u8, B: Recv, T>(
    set: Set<'_, 'd, A, C, ID, B>,
    handle: id::Handle<A::Identity, ID>,
    action: impl FnOnce(Access<'_, 'd, ID, B>) -> T,
) -> T {
    set.run(handle, |found| found.map(|(_, conn)| action(conn)))
        .expect("live QUIC connection")
}

type Host<'d, const ID: u8, H, B = Vec<u8>, A = Idle, M = owner::Owned, Q = Frozen<'d>> =
    Endpoint<'d, ID, Bundle<H, A, M, Native<'d, ID, H, B, Q>>>;

type EndpointSession<T> = Result<Result<T, session::Error<T>>, Error>;

fn assert_session<T: Debug>(native: Result<EndpointSession<T>, String>) -> T {
    native
        .expect("QUIC driver creation and retirement")
        .expect("QUIC endpoint setup")
        .expect("QUIC session retirement")
}
