use o3::base::Either;
use std::{convert::Infallible, task::Poll};

use dope::core::{
    dope_sys::thread::signal::Source,
    driver::{life::domain::Place, settings::Config},
    executor::{
        self,
        session::PROPAGATE,
        task::{PollFn, Race, Ready, batch},
    },
    signal::{self, Signal},
};
use dope_test::reclaim::Events;

pub mod common;
use common::runtime::profile::Tasks;

fn terminate() {
    // SAFETY: this single-threaded executable owns its SIGTERM receiver.
    assert_eq!(unsafe { libc::kill(libc::getpid(), libc::SIGTERM) }, 0);
}

fn main() {
    for phase in 0..4 {
        Source::scope(|source| {
            let mut signal = Signal::new(source);
            for round in 0..2 {
                let mut reports = Events::default();
                let result = executor::Build::try_build(
                    &mut signal,
                    Config::for_profile::<Tasks>(),
                    &mut Place::default(),
                )
                .map_err(|error| format!("{:?}", error.kind()))
                .expect("signal registration")
                .run(
                    (),
                    (),
                    |(), _, scope, _: &mut (), _| {
                        if round == 0 && phase != 0 {
                            PROPAGATE
                                .run(scope, (), (), |app| {
                                    terminate();
                                    if phase == 1 {
                                        let _request = app.run(()).expect("ordinary shutdown");
                                    } else if phase == 3 {
                                        app.drive((), Ready::new(())).expect("completed root");
                                    }
                                })
                                .expect("earlier application");
                        }
                        PROPAGATE
                            .run(scope, (), (), |app| {
                                signal::App::with(app, |mut app, mut signal| {
                                    let root = dope_fiber::fiber!('_ => async move {
                                        if round == 0 && phase == 0 {
                                            assert!(matches!(
                                                Race::new(&mut signal, Ready::new(())).await,
                                                Either::Right(())
                                            ));
                                            terminate();
                                        }
                                        let mut pool = batch::Pool::<1>::acquire()
                                            .await
                                            .expect("signal group");
                                        batch::Join::from_array(&mut pool, [&mut signal])
                                            .await
                                            .expect("signal completion")
                                            .next()
                                            .expect("signal output")
                                            .expect("termination read");
                                        let mut yielded = false;
                                        PollFn::new(|context| {
                                            if yielded {
                                                Poll::Ready(())
                                            } else {
                                                yielded = true;
                                                context.wake();
                                                Poll::Pending
                                            }
                                        }).await;
                                        42
                                    });
                                    app.drive((), root).expect("cleanup drive")
                                })
                            })
                            .map(|value| assert_eq!(value, 42))
                            .expect("signal application");
                    },
                    &mut reports,
                );
                if let Some(event) = reports.0.first() {
                    panic!("reclaimed: {event:?}");
                }
                result
                    .map_err(|error| format!("{:?}", error.cause()))
                    .expect("generation");
                assert!(matches!(signal.result(), Some(Ok(()))));
            }
            Ok::<_, Infallible>(())
        })
        .expect("signal scope");
    }
}
