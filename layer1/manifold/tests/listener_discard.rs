pub mod common;

use common::manifold::listener::reached;

use std::{
    cell::Cell,
    marker,
    net::Shutdown,
    rc::Rc,
    time::{Duration, Instant},
};

use common::{
    manifold::listener::pipeline::discard::{
        ACK, Discard, Event, Finish, Payload, PAYLOAD, PREFIX, REQUEST,
    },
    scenario::case::listener::Listener,
};
use dope_core::driver::route::KeyTag;
use dope_manifold::{
    app::{env::Bundle, receive},
    network::listener::{self, handler::Application},
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_manifold::network::wire::Identity;
use dope_test::harness::{
    GUARD,
    peer::{self, Peer},
    signals::{Gate, Progress as _},
};

fn observe(event: Event<'_>) {
    use dope_manifold::network::wire::receive::discard;
    assert!(match event {
        Event::Request(bytes) => bytes == REQUEST,
        Event::Payload(bytes) => PAYLOAD.starts_with(bytes),
        Event::Length(len) => len == PAYLOAD.len(),
        Event::Discard(start) => matches!(start, discard::Start::Started),
        Event::Discarded => true,
        Event::Deadline(armed) => armed.is_ok(),
        Event::Write(result) => matches!(result, Ok(())),
    });
}

#[test]
fn borrowed_keeps_payload() {
    run::<receive::Borrowed, _>(observe);
}

#[test]
fn retained_keeps_payload() {
    run::<receive::Owned, _>(observe);
}

fn run<I, F: for<'a> Fn(Event<'a>)>(observe: F)
where
    for<'d> Payload<I, F>: Application<'d, 'd, KeyTag<0>, Wire = Identity, Input = I>,
    for<'watch, 'd> listener::Listener<
        'watch, 'd, 'd, KeyTag<0>, Payload<I, F>, Bundle<Tcp, Identity, Throughput>,
    >: dope_core::executor::raw::App<'d>,
{
    let gate = Gate::new();
    let retired = Gate::new();
    let scenario_listener = Listener::<I>::new::<64>(Default::default());
    let (scenario_application, scenario_wire) = (
        Payload {
            gate: gate.clone(),
            retired: retired.clone(),
            input: marker::PhantomData,
            observe,
        },
        Identity,
    );
    let scenario_runtime = scenario_listener
        .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
        .expect("listener layout");
    scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
        let mut request = PREFIX.to_vec();
        request.extend_from_slice(PAYLOAD);
        Peer::at(case.addr())
            .exchange(request, |peer| {
                reached(case.try_wait(&retired, 1), retired.hits(), 1);
                assert_eq!(
                    peer.finish()
                        .expect("finish client peer")
                        .expect("client peer failed"),
                    PAYLOAD
                );
                assert_eq!(gate.hits(), 1);
            })
            .expect("spawn payload peer");
    },
        )
    }),
);
}

#[test]
fn partial_prefix_finishes() {
    let expired = Gate::new();
    let close_at = Rc::new(Cell::new(None));
    for finish in [
        Finish::Prefix(close_at.clone()),
        Finish::Eof(close_at.clone()),
        Finish::Timeout(expired.clone()),
    ] {
        close_at.set(None);
        let complete = matches!(finish, Finish::Prefix(_));
        let eof = matches!(finish, Finish::Eof(_));
        let timeout = matches!(finish, Finish::Timeout(_));
        let discarded = Cell::new(0);
        let closed = Gate::new();
        let retired = Gate::new();
        let scenario_listener = Listener::<receive::Coupled>::new::<4>(Default::default());
        let (scenario_application, scenario_wire) = (
            Discard {
                gate: closed.clone(),
                retired: retired.clone(),
                finish,
                observe: |event: Event<'_>| match event {
                    Event::Discarded => discarded.set(discarded.get() + 1),
                    event => observe(event),
                },
            },
            Identity,
        );
        let scenario_runtime = scenario_listener
            .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
            .expect("listener layout");
        scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
            Peer::at(case.addr())
                .with(
                    move |socket| -> Result<(Option<Instant>, Vec<u8>), peer::Error> {
                        socket.write_all(REQUEST)?;
                        let mut ack = [0; ACK.len()];
                        socket.read_exact(&mut ack)?;
                        assert_eq!(ack, ACK);
                        if !timeout {
                            socket.write_all(&PREFIX[..PREFIX.len() - 1])?;
                            socket.read_wait(Some(Duration::from_millis(20)))?;
                            let error = socket.read(&mut [0]).expect_err(
                                "incomplete prefix must keep the connection open",
                            );
                            assert!(matches!(error, peer::Error::TimedOut)
                                || matches!(error, peer::Error::Syscall(error) if error.is_block()));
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
                        reached(case.try_wait(&retired, 1), retired.hits(), 1);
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
                        assert_eq!(discarded.get(), u32::from(complete));
                    },
                )
                .expect("spawn prefix peer");
        },
        )
    }),
);
    }
}
