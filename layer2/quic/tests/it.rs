use dope_quic::{
    conn::{id, scope::Access},
    runtime::{
        endpoint::{Bundle, Endpoint, Idle, Native, owner},
        mux::{auth, router::Set},
    },
    stream::Recv,
};

pub mod common;

use common::runtime::Error;
use dope::core::executor::session;
use dope_test::alloc::Tracker;
use o3::buffer::pool::borrowed::Frozen;
use std::fmt::Debug;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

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

#[test]
fn initial_after_handshake() {
    use common::peer::Initial;
    use dope_quic::wire::{packet::long::Admission, varint::VarInt};

    let dcid = [7; 8];
    let mut wire = vec![0xe0, 0, 0, 0, 1, 8];
    wire.extend_from_slice(&dcid);
    wire.push(0);
    let length = 1200 - wire.len() - 2;
    wire.extend_from_slice(VarInt::from_usize(length).expect("length").pack().as_ref());
    wire.resize(1200, 0);
    assert!(Admission::try_new(wire.as_slice()).is_err());
    let initial = Initial::new(&dcid, &[3; 8], 0)
        .token(b"next")
        .seal(&[0])
        .expect("Initial");
    wire.extend_from_slice(&initial);
    let selected = Admission::try_new(wire.as_slice()).expect("coalesced Initial");
    assert_eq!(selected.token(), b"next");
    assert_eq!(selected.scid().into_slice(), &[3; 8]);
    assert_eq!(selected.into_inner().len(), wire.len());
}

mod client;
mod conn;
mod endpoint;
mod packet;
mod receive;
mod runtime;
mod stream;
