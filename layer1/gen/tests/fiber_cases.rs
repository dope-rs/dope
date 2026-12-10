use std::{cell::Cell, rc::Rc};

use dope_test::{fibers::TEST, harness::scenario::TIMEOUT};
use engine::core::executor::{Build as _, session::PROPAGATE};

use crate::common::{
    native,
    owners::{self, Order},
};
use fibers::{dope, fiber};
pub mod common;

use engine::core::executor::task::Ready;

use crate::common::fibers::*;

#[test]
fn storage_reuses_maximum() {
    let one = fiber!('_ => async move {
        {
            let storage: [u8; 4096] = [1; 4096];
            Ready::new(()).await;
            storage[0] as usize
        }
    });
    let series = fiber!('_ => async move {
        let first = {
            let storage: [u8; 4096] = [1; 4096];
            Ready::new(()).await;
            storage[0] as usize
        };
        let second = {
            let storage: [u8; 4096] = [2; 4096];
            Ready::new(()).await;
            storage[0] as usize
        };
        first + second
    });
    assert!(std::mem::size_of_val(&series) <= std::mem::size_of_val(&one) + 64);
}

#[test]
fn nested_await_completes() {
    ().run(
        native::CONFIG,
        (),
        (),
        &mut native::Report,
        |_, _, session| {
            let retained = Rc::new(());
            let captured = Rc::clone(&retained);
            let fiber = fiber!('_ => async move {
                let (r#__dope_brand___, __dope_brand_, r#__dope_brand) = (7usize, 2, 1);
                let __dope_fiber = r#__dope_brand___.max(__dope_brand_.min(r#__dope_brand));
                let mut count = 0;
                let value = Ready::new({
                    count += 1;
                    Ready::new(__dope_fiber).await
                }).await;
                assert_eq!(Rc::strong_count(borrowed(&{
                    count += 1;
                    Rc::clone(&captured)
                }).await), 3);
                assert_eq!(Rc::strong_count(&captured), 2);
                (value, count, __dope_fiber)
            });
            let result = PROPAGATE.run(session, App { dummy: Dummy }, TIMEOUT, |app| {
                let order = Cell::new(0);
                let build =
                    || owners::patterns(1, (Order(&order, 1), Order(&order, 2)), Order(&order, 3));
                let stopped = app
                    .drive((), TEST.poll_once(build()))
                    .expect("borrowed patterns suspend");
                assert_eq!(stopped, None);
                assert_eq!(order.replace(0), 312);
                let output = app.drive((), build()).expect("borrowed patterns complete");
                assert_eq!(output, (2, 0));
                assert_eq!(order.get(), 342);
                app.drive((), fiber)
            });
            assert_eq!(Rc::strong_count(&retained), 1);
            result.map_err(|cause| format!("{cause:?}"))
        },
        |result| {
            assert!(
                matches!(&result, Ok(Ok(Ok(value))) if *value == (7, 2, 7)),
                "{:?}",
                result,
            );
        },
    );
}

#[test]
fn std_macros_lower() {
    ().run(
        native::CONFIG,
        (),
        (),
        &mut native::Report,
        |_, _, session| {
            let fiber = fiber!('_ => async move {
                let values = vec![
                    Ready::new(1usize).await,
                    Ready::new(2usize).await,
                    3,
                ];
                let formatted = format!("{}", Ready::new(7usize).await);
                let matched = matches!(Ready::new(Some(3usize)).await, Some(3));
                ::core::assert!(::core::matches!(
                    Ready::new(Some(2usize)).await,
                    Some(value) if vec![Ready::new(value).await; Ready::new(2usize).await]
                        == [2, 2]
                ));
                (values, formatted, matched)
            });
            PROPAGATE
                .run(session, App { dummy: Dummy }, TIMEOUT, |app| {
                    app.drive((), fiber)
                })
                .map_err(|cause| format!("{cause:?}"))
        },
        |result| {
            assert!(
                matches!(&result, Ok(Ok(Ok((values, text, matched))))
                if values.as_slice() == [1, 2, 3] && text == "7" && *matched),
                "{:?}",
                result,
            );
        },
    );
}

#[test]
fn clone_keeps_local_owned() {
    ().run(
        native::CONFIG,
        (),
        (),
        &mut native::Report,
        |_, _, session| {
            let fiber = fiber!('_ => async move {
                let ranking = Ranking;
                let user = String::from("alice").into_bytes();
                match ranking.rank(user.clone()).await {
                    Ok(Some(rank)) => (user, rank),
                    Ok(None) | Err(()) => (user, 0),
                }
            });
            PROPAGATE
                .run(session, App { dummy: Dummy }, TIMEOUT, |app| {
                    app.drive((), fiber)
                })
                .map_err(|cause| format!("{cause:?}"))
        },
        |result| {
            assert!(
                matches!(&result, Ok(Ok(Ok((user, rank))))
                if user.as_slice() == b"alice" && *rank == 5),
                "{:?}",
                result,
            );
        },
    );
}
