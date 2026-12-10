use dope_test::harness::scenario::TIMEOUT;
use engine::core::executor::{Build as _, session::PROPAGATE};

use crate::common::native;
use fibers::{dope, fiber_fn};
pub mod common;

use std::marker::PhantomData;

use engine::core::executor::task::Ready;

use crate::common::{fibers::Scoped, macros};

#[test]
fn scoped_fibers_complete() {
    ().run(
        native::CONFIG,
        (),
        (),
        &mut native::Report,
        |_, _, sess| {
            let result = PROPAGATE.run(sess, macros::Dispatcher::default(), TIMEOUT, |app| {
                let output = app
                    .drive((), sum_repeated())
                    .expect("repeated fiber stalled");
                assert_eq!(output, 10);

                let value = String::from("application-scope");
                let scoped = Scoped {
                    value: &value,
                    driver: PhantomData,
                };
                let fiber = scoped.ready();
                {
                    let output = app.drive((), fiber).expect("scoped fiber stalled");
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

#[fiber_fn('d)]
async fn sum_repeated<'d>() -> usize {
    let mut sum = 0usize;
    for value in 1usize..=4 {
        sum += Ready::new(value).await;
    }
    sum
}
