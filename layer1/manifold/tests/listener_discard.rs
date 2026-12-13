use dope_manifold::network::listener::native::Fixed;
use dope_test::turn::Reach as _;
pub mod common;

use std::{
    cell::Cell,
    marker,
    net::Shutdown,
    time::{Duration, Instant},
};

use common::{
    manifold::listener::pipeline::discard::{
        ACK, Discard, Finish, PAYLOAD, PREFIX, Payload, REQUEST,
    },
    scenario::case::Listener,
};
use dope_core::driver::route::KeyTag;
use dope_core::executor;
use dope_manifold::network::wire::Identity;
use dope_manifold::{
    app::{env::Bundle, receive},
    network::listener::{
        self,
        handler::{Application, Timing},
        topology,
    },
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::harness::{
    GUARD,
    peer::{self, Peer},
    signals::{LocalGate, Progress as _},
};
use dope_test::turn;

#[test]
fn payload_modes() {
    run::<receive::Delivery<receive::Borrowed, false, false>>();
    run::<receive::Delivery<receive::Retained, false, false>>();
}

fn run<I>()
where
    I: receive::Mode<Identity>,
    for<'a, 'd> Payload<'a, I>:
        Application<'d, 'd, KeyTag<0>, Wire = Identity, Input = I, Native = Fixed, Peer = ()>,
    for<'a, 'watch, 'd> listener::Listener<
        'watch,
        'd,
        'd,
        topology::Bundle<KeyTag<0>, Payload<'a, I>, Bundle<Tcp, Identity, Throughput>>,
    >: executor::raw::App<'d>,
{
    let gates: [LocalGate; 2] = Default::default();
    let [gate, retired] = gates.each_ref().map(LocalGate::handle);
    let setup = Listener::<I>::new::<64>(Default::default());
    let run = setup
        .run::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
            Payload {
                gate,
                retired,
                input: marker::PhantomData,
            },
            Identity,
            |case| {
                let mut request = PREFIX.to_vec();
                request.extend_from_slice(PAYLOAD);
                Peer::at(case.inspect().local_addr()).exchange(request, |peer| {
                    let wait = turn::TEST.try_wait(case, &retired, 1);
                    (wait, peer.finish(), gate.hits())
                })
            },
        )
        .expect("listener lifecycle");
    let (wait, reply, closed) = run.expect("spawn payload peer");
    wait.expect("drive progress");
    assert_eq!(
        reply.expect("finish client peer").expect("client peer"),
        PAYLOAD
    );
    assert_eq!(closed, 1);
}

#[test]
fn partial_prefix_finishes() {
    let expired = LocalGate::new();
    let expired = expired.handle();
    let close_at = Cell::new(None);
    for finish in [
        Finish::Prefix(&close_at),
        Finish::Eof(&close_at),
        Finish::Timeout(expired),
    ] {
        close_at.set(None);
        let complete = matches!(finish, Finish::Prefix(_));
        let eof = matches!(finish, Finish::Eof(_));
        let timeout = matches!(finish, Finish::Timeout(_));
        let gates: [LocalGate; 3] = Default::default();
        let [closed, retired, dropped] = gates.each_ref().map(LocalGate::handle);
        let mut setup = Listener::<receive::Delivery<receive::Borrowed, false, true>>::new::<4>(
            Default::default(),
        );
        setup.timing = if timeout {
            Timing::Timeout(Duration::from_millis(100))
        } else {
            Timing::Disabled
        };
        setup.run::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
            Discard {
                gate: closed,
                retired,
                finish,
                dropped,
            },
            Identity,
            |case| {
                Peer::at(case.inspect().local_addr())
                    .with(
                        move |socket| -> Result<(Option<Instant>, Vec<u8>), peer::Error> {
                            socket.write_all(REQUEST)?;
                            let mut ack = [0; ACK.len()];
                            socket.read_exact(&mut ack)?;
                            assert_eq!(ack, ACK);
                            if !timeout {
                                socket.write_all(&PREFIX[..PREFIX.len() - 1])?;
                                socket.read_wait(Some(Duration::from_millis(20)))?;
                                let read = socket.read(&mut [0]);
                                assert!(
                                    read == Err(peer::Error::TimedOut)
                                        || matches!(read, Err(peer::Error::Syscall(error)) if error.is_block()),
                                    "incomplete prefix must keep the connection open: {read:?}"
                                );
                                socket.read_wait(Some(GUARD))?;
                            }
                            let released = (!timeout).then(Instant::now);
                            if complete {
                                socket.write_all(&PREFIX[PREFIX.len() - 1..])?;
                            } else if eof {
                                socket.shutdown(Shutdown::Write)?;
                            }
                            let mut trailing = Vec::new();
                            socket.read_to_end(&mut trailing)?;
                            Ok((released, trailing))
                        },
                        |peer| {
                            case.reach(&retired, 1);
                            let (released, trailing) = peer
                                .finish()
                                .expect("finish prefix peer")
                                .expect("prefix peer");
                            assert!(trailing.is_empty());
                            if let Some(released) = released {
                                assert!(
                                    close_at.get().expect("close timestamp") >= released,
                                    "incomplete prefix closed early"
                                );
                            }
                            assert_eq!(closed.hits(), 1);
                            assert_eq!(expired.hits(), u32::from(timeout));
                            assert_eq!(dropped.hits(), u32::from(complete));
                        },
                    )
                    .expect("spawn prefix peer");
            },
        ).expect("listener lifecycle");
    }
}
