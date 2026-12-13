use dope_core::executor::root::Runner as _;
use std::{net, task::Poll, time::Duration};

use dope_core::{
    driver::settings,
    executor::{drive, root, session::PROPAGATE},
};
use dope_test::harness::{
    Executor,
    observe::Trace,
    peer::{AcceptScript, Error, Peer, Stream, TcpAcceptor, TcpScript},
    scenario::process::Deadline,
};
use dope_test::reclaim::Events;

#[test]
fn cancel_precedes_ready() {
    for nowait in [false, true] {
        AcceptScript::with(
            move |listener| {
                let stream = listener.accept().expect("accept");
                stream.write_all(&[1]).expect("ready");
                assert!(matches!(
                    listener.accept_for(Duration::from_secs(1)),
                    Err(Error::Cancelled)
                ));
                stream.nonblock(nowait);
                let mut byte = [0];
                for result in [
                    stream.read(&mut byte),
                    stream.write(&[1]),
                    stream.writev(&[&[1]]),
                ] {
                    assert!(matches!(result, Err(Error::Cancelled)));
                }
                assert_eq!(stream.read(&mut []).expect("empty read"), 0);
                assert_eq!(stream.write(&[]).expect("empty write"), 0);
                assert_eq!(stream.writev(&[&[], &[]]).expect("empty vectors"), 0);
            },
            |peer| {
                let socket = Peer::at(peer.addr()).try_connect().expect("connect");
                socket.read_exact(&mut [0]).expect("worker ready");
                socket.write_all(&[1]).expect("readable data");
                socket.shutdown(net::Shutdown::Write).expect("readable EOF");
                drop(peer);
            },
        )
        .expect("script");
    }
}

#[test]
fn native_is_not_cancelled() {
    Deadline::with(Duration::from_secs(5), |_| {
        TcpScript::with(
            |stream| {
                stream.nonblock(true);
                assert!(
                    matches!(stream.read(&mut [0]), Err(Error::Syscall(error)) if error.is_block())
                );
                stream.nonblock(false);
                stream
                    .read_wait(Some(Duration::from_millis(1)))
                    .expect("timeout");
                assert!(matches!(stream.read(&mut [0]), Err(Error::TimedOut)));
                stream.write_all(&[1]).expect("ready for EOF");
                stream
                    .read_wait(Some(Duration::from_secs(1)))
                    .expect("EOF timeout");
                assert_eq!(stream.read(&mut [0]).expect("EOF"), 0);
            },
            |peer| {
                let socket = Peer::at(peer.addr()).try_connect().expect("connect");
                socket.read_exact(&mut [0]).expect("worker ready");
                let mut reports = Events::default();
                Executor(peer.completion(), settings::Config::default())
                    .try_run(&mut reports, |core, _: &mut (), _| {
                        let trace = Trace::<_, 0>::new();
                        PROPAGATE
                            .run(core, &trace, (), |app| {
                                let result = app.run_turns((), Shutdown(&socket));
                                assert!(matches!(result, Err(drive::Error::Shutdown)));
                            })
                            .expect("application cleanup");
                    })
                    .expect("executor completion");
                reports.assert_stop();
                peer.finish().expect("finish");
            },
        )
    })
    .expect("watchdog")
    .expect("script");
}

#[test]
fn standalone_accept_peek() {
    let listener = TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("bind");
    assert!(listener.try_accept().expect("empty listener").is_none());
    let client = Peer::at(listener.local_addr().expect("address"))
        .connect_from((net::Ipv4Addr::LOCALHOST, 0).into())
        .expect("connect");
    let server = listener
        .accept_for(Duration::from_secs(1))
        .expect("accept")
        .expect("connected client");
    assert_eq!(
        server.peer_addr().expect("bound peer").ip(),
        net::Ipv4Addr::LOCALHOST
    );
    assert_eq!(client.writev(&[b"pe", b"", b"ek"]).expect("write"), 4);
    let mut first = [0];
    assert_eq!(server.peek(&mut first).expect("peek"), 1);
    assert_eq!(first, [b'p']);
    let mut bytes = [0; 4];
    server.read_exact(&mut bytes).expect("unconsumed input");
    assert_eq!(&bytes, b"peek");
}

struct Shutdown<'a>(&'a Stream<'a>);
impl<'d> root::Root<'d> for Shutdown<'_> {
    type Output = ();
    const ADMITTED: bool = true;
    fn poll(call: root::Context<'_, 'd, Self>) -> Poll<()> {
        call.into_parts()
            .0
            .0
            .shutdown(net::Shutdown::Write)
            .expect("EOF");
        Poll::Pending
    }
}
