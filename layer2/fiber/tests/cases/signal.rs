use dope_test::harness::scenario::process::{Child, Entry};
use std::{convert::Infallible, ops::ControlFlow};

use dope::core::{
    dope_sys::thread::signal::Source,
    driver::settings::Config,
    executor::{
        session::PROPAGATE,
        signal::{self, Signal},
    },
};
use dope_fiber::{
    session::Drive as _,
    task::{Race, Ready, batch},
};
use dope_test::harness::{Executor, scenario::Signal::Terminate};
use o3::base::Either;

use crate::common::{poll::Yield, runtime::profile::Tasks};

pub(crate) struct Scenario;

impl Entry for Scenario {
    extern "C" fn run() {
        for phase in 0..4 {
            Source::scope(|source| {
                let mut signal = Signal::new(source);
                for round in 0..2 {
                    Executor(&mut signal, Config::for_profile::<Tasks>())
                        .try_clean::<()>(|scope, (), _| {
                            if round == 0 && phase != 0 {
                                PROPAGATE
                                    .run(scope, (), (), |app| {
                                        Terminate.try_send().expect("deliver SIGTERM");
                                        if phase == 1 {
                                            let _request = app.run(()).expect("ordinary shutdown");
                                        } else if phase == 3 {
                                            assert!(matches!(
                                                app.drive_until((), app.bind(Ready::new(()))),
                                                Ok(ControlFlow::Break(()))
                                            ));
                                        }
                                    })
                                    .expect("earlier application");
                            }
                            let value = PROPAGATE
                                .run(scope, (), (), |app| {
                                    signal::App::with(app, |mut app, mut signal| {
                                        let root = dope_fiber::fiber!('_ => async move {
                                            if round == 0 && phase == 0 {
                                                assert!(matches!(
                                                    Race::new(&mut signal, Ready::new(())).await,
                                                    Either::Right(())
                                                ));
                                                Terminate.try_send().expect("deliver SIGTERM");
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
                                            Yield::new().await;
                                            42
                                        });
                                        app.drive((), root).expect("cleanup drive")
                                    })
                                })
                                .expect("signal application");
                            assert_eq!(value, 42);
                        })
                        .expect("generation");
                    assert!(matches!(signal.result(), Some(Ok(()))));
                }
                Ok::<_, Infallible>(())
            })
            .expect("signal scope");
        }
    }
}

#[test]
fn generations() {
    Child::try_main::<Scenario>("cases::signal::generations").expect("isolated process");
}
