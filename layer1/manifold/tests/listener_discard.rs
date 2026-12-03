use dope_core::driver::{life::creation::Cause, settings::errors::Claim};
use dope_test::reclaim::Reports;
use std::convert::Infallible;
pub mod common;

use std::{
    cell::Cell,
    marker,
    net::Shutdown,
    rc::Rc,
    time::{Duration, Instant},
};

use common::{
    manifold::listener::pipeline::discard::{
        ACK, Discard, Event, Finish, PAYLOAD, PREFIX, Payload, REQUEST,
    },
    scenario::case::{Failure, Listener},
};
use dope_core::driver::route::KeyTag;
use dope_core::executor;
use dope_manifold::network::wire::{Identity, receive::discard};
use dope_manifold::{
    app::{env::Bundle, receive},
    network::listener::{
        self,
        handler::{Application, Timing},
    },
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::fibers::{self, Run};
use dope_test::harness::{
    GUARD,
    peer::{self, Peer},
    signals::{Gate, Progress as _},
};

#[test]
fn payload_modes() {
    let observe = |event: Event<'_>| match event {
        Event::Payload(bytes) => assert!(PAYLOAD.starts_with(bytes)),
        Event::Length(len) => assert_eq!(len, PAYLOAD.len()),
        Event::Write(result) => result.expect("output admission"),
        event => assert!(
            matches!(event, Event::Discard(discard::Start::Started)),
            "header prefix: {:?}",
            match event {
                Event::Prefix(cause) => Some(cause),
                _ => None,
            }
        ),
    };
    for result in [
        run::<receive::Borrowed, _>(observe, |native| {
            native
                .expect("native lifecycle")
                .expect("application lifecycle")
        }),
        run::<receive::Owned, _>(observe, |native| {
            native
                .expect("native lifecycle")
                .expect("application lifecycle")
        }),
    ] {
        let (reports, outcome) = result.expect("listener layout");
        let (wait, reply, closed) = outcome
            .expect("application executed")
            .expect("spawn payload peer");
        wait.expect("drive progress");
        assert_eq!(
            reply.expect("finish client peer").expect("client peer"),
            PAYLOAD
        );
        assert_eq!(closed, 1);
        assert!(
            reports.events().expect("reclaimed events").is_empty(),
            "{reports:?}"
        );
    }
}

fn run<I, F: for<'a> Fn(Event<'a>)>(
    observe: F,
    finish: impl for<'e> FnOnce(Result<Result<(), Failure<()>>, Cause<'e, &'e Infallible>>),
) -> Result<
    (
        Reports<1>,
        Option<
            Result<
                (
                    Result<(), Run>,
                    Result<Result<Vec<u8>, peer::Exchange>, peer::Finish>,
                    u32,
                ),
                peer::Spawn,
            >,
        >,
    ),
    Claim,
>
where
    I: receive::Mode<Identity>,
    for<'d> Payload<I, F>: Application<'d, 'd, KeyTag<0>, Wire = Identity, Input = I>,
    for<'watch, 'd> listener::Listener<'watch, 'd, 'd, KeyTag<0>, Payload<I, F>, Bundle<Tcp, Identity, Throughput>>:
        executor::raw::App<'d>,
{
    let gate = Gate::new();
    let retired = Gate::new();
    let setup = Listener::<I>::new::<64>(Default::default());
    let (logic, wiring) = (
        Payload {
            gate: gate.clone(),
            retired: retired.clone(),
            input: marker::PhantomData,
            observe,
        },
        Identity,
    );
    let mut outcome = None;
    let reports = setup.try_run::<Bundle<Tcp, Identity, Throughput>, _, _>(
        logic,
        wiring,
        |case| {
            let mut request = PREFIX.to_vec();
            request.extend_from_slice(PAYLOAD);
            outcome = Some(
                Peer::at(case.inspect().local_addr()).exchange(request, |peer| {
                    let wait = fibers::TEST.try_wait(case, &retired, 1);
                    (wait, peer.finish(), gate.hits())
                }),
            );
        },
        finish,
    )?;
    Ok((reports, outcome))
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
        let dropped = Cell::new(0);
        let closed = Gate::new();
        let retired = Gate::new();
        let mut setup = Listener::<receive::Coupled>::new::<4>(Default::default());
        setup.timing = if timeout {
            Timing::Timeout(Duration::from_millis(100))
        } else {
            Timing::Disabled
        };
        let (logic, wiring) = (
            Discard {
                gate: closed.clone(),
                retired: retired.clone(),
                finish,
                observe: |event: Event<'_>| match event {
                    Event::Discarded => dropped.set(dropped.get() + 1),
                    Event::Request(bytes) => assert_eq!(bytes, REQUEST),
                    Event::Deadline(result) => result.expect("deadline admission"),
                    Event::Write(result) => result.expect("output admission"),
                    event => assert!(
                        matches!(event, Event::Discard(discard::Start::Started)),
                        "header prefix: {:?}",
                        match event {
                            Event::Prefix(cause) => Some(cause),
                            _ => None,
                        }
                    ),
                },
            },
            Identity,
        );
        {
            let reports = setup.try_run::<Bundle<Tcp, Identity, Throughput>, _, _>(
                logic,
                wiring,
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
                                    let error = socket.read(&mut [0]).err().expect(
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
                                fibers::TEST.try_wait(case, &retired, 1).expect("retirement");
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
                                assert_eq!(dropped.get(), u32::from(complete));
                            },
                        )
                        .expect("spawn prefix peer");
                },
                |native| native.expect("native lifecycle").expect("application lifecycle"),
            )
                .expect("listener layout");
            assert!(
                reports.events().expect("reclaimed events").is_empty(),
                "{reports:?}"
            );
        }
    }
}
