use o3::base::Either;
use std::{convert::Infallible, task::Poll};

use dope::core::{
    executor::{
        self,
        task::{Ready, batch, poll_fn, race::Race},
    },
    platform::signal::Source,
    signal::Signal,
};
use dope_test::reclaim::Events;

pub mod common;
use common::runtime::{Empty, profile::Tasks, terminate};

fn main() {
    for phase in 0..4 {
        Source::scope(|source| {
            let mut signal = Signal::new(source);
            for generation in 0..2 {
                let executor = executor::Build::try_build(
                    &mut signal,
                    dope::core::driver::settings::Config::for_profile::<Tasks>(),
                )
                .map_err(|error| format!("{:?}", error.kind()))
                .expect("signal registration");
                {
                    let mut reports = Events::default();
                    let result = executor.run(
                        (),
                        (),
                        |(), _, scope| {
                            if generation == 0 && phase != 0 {
                                scope
                                    .with_app(Empty, |app| {
                                        terminate();
                                        if phase == 1 {
                                            let _request = app.run().expect("ordinary shutdown");
                                        } else if phase == 3 {
                                            app.drive(Ready::new(())).expect("completed root");
                                        }
                                    })
                                    .expect("earlier application");
                            }
                            scope
                                .with_app(Empty, |app| {
                                    app.with_signal(|mut app, mut signal| {
                                        let root = dope_fiber::fiber!('_ => async move {
                                            if generation == 0 && phase == 0 {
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
                                            poll_fn(|context| {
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
                                        app.drive(root).expect("cleanup drive")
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
                        .as_ref()
                        .map_err(|error| error.cause())
                        .expect("generation");
                };
                assert!(matches!(signal.result(), Some(Ok(()))));
            }
            Ok::<_, Infallible>(())
        })
        .expect("signal scope");
    }
}
