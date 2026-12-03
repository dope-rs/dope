use dope_test::harness::scenario::TIMEOUT;
use engine::core::executor::{Build as _, session::Session};

use crate::common::native;
pub mod common;

use std::marker::PhantomData;

use engine::core::executor::task::Ready;

use crate::common::{fibers::Scoped, macros};

#[test]
fn repeated_awaits() {
    ().run(
        native::CONFIG,
        (),
        (),
        &mut native::Report,
        |_, _, sess| {
            let result = Session::run_for(sess, macros::Dispatcher::default(), TIMEOUT, |app| {
                let output = app
                    .drive(sum_repeated())
                    .expect("repeated fiber stalled");
                assert_eq!(output, 10)
            });
            assert!(result.is_ok(), "application teardown");
        },
        |result| {
            assert!(result.is_ok(), "{result:?}");
        },
    );
}

#[test]
fn impl_lifetime() {
    ().run(
        native::CONFIG,
        (),
        (),
        &mut native::Report,
        |_, _, sess| {
            let result = Session::run_for(sess, macros::Dispatcher::default(), TIMEOUT, |app| {
                let value = String::from("application-scope");
                let scoped = Scoped {
                    value: &value,
                    driver: PhantomData,
                };
                let fiber = scoped.ready();
                {
                    let output = app.drive(fiber).expect("scoped fiber stalled");
                    assert_eq!(output, value)
                }
            });
            assert!(result.is_ok(), "application teardown");
        },
        |result| {
            assert!(result.is_ok(), "{result:?}");
        },
    );
}

#[fibers::fiber_fn('d, crate = ::fibers)]
async fn sum_repeated<'d>() -> usize {
    let mut sum = 0usize;
    for value in 1usize..=4 {
        sum += Ready::new(value).await;
    }
    sum
}
