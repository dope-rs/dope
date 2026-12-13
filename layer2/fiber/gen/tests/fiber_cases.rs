use dope_test::{
    harness::{Executor, scenario::TIMEOUT},
    turn::TEST,
};
use engine::core::executor::session::PROPAGATE;
use fibers::{
    fiber,
    session::Drive as _,
    task::{PollFn, Ready},
};
use std::{cell::Cell, rc::Rc, task::Poll};

pub mod common;

use common::{fibers::*, native, owners::Order, poll::Probe as _};

#[test]
fn storage_reuses_maximum() {
    let one = fiber!('_, fibers => async move {
        {
            let storage: [u8; 4096] = [1; 4096];
            Ready::new(()).await;
            storage[0] as usize
        }
    });
    let series = fiber!('_, fibers => async move {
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
fn expressions() -> Result<(), String> {
    Executor((), native::CONFIG).try_run(&mut native::Report, |session, _: &mut (), _| {
        let retained = Rc::new(());
        let captured = Rc::clone(&retained);
        let fiber = fiber!('_, fibers => async move {
            let (r#__dope_brand___, __dope_brand_, r#__dope_brand) = (7usize, 2, 1);
            let __dope_fiber = r#__dope_brand___.max(__dope_brand_.min(r#__dope_brand));
            let mut count = 0;
            let value = Ready::new({
                count += 1;
                Ready::new(__dope_fiber).await
            }).await;
            assert_eq!(Rc::strong_count(Dummy::borrowed(&{
                count += 1;
                Rc::clone(&captured)
            }).await), 3);
            assert_eq!(Rc::strong_count(&captured), 2);
            (value, count, __dope_fiber)
        });
        PROPAGATE
            .run(session, App { dummy: Dummy }, TIMEOUT, |app| {
                let order = Cell::new(0);
                let seen = &order;
                let make = fiber!('_, fibers => async move |(_, _)| {
                    Ready::new(seen.get()).await
                });
                let owner = make((Order(&order, 1), Order(&order, 2)));
                assert_eq!(order.get(), 0);
                assert_eq!(app.drive((), owner).expect("wildcard arguments"), 0);
                assert_eq!(order.replace(0), 12);
                let build =
                    || Order::patterns(1, (Order(&order, 1), Order(&order, 2)), Order(&order, 3));
                let stopped = app
                    .drive((), TEST.poll_once(build()))
                    .expect("borrowed patterns suspend");
                assert_eq!(stopped, None);
                assert_eq!(order.replace(0), 312);
                let output = app.drive((), build()).expect("borrowed patterns complete");
                assert_eq!(output, (2, 0));
                assert_eq!(order.get(), 342);
                assert_eq!(app.drive((), fiber).expect("nested await"), (7, 2, 7));

                let macros = fiber!('_, fibers => async move {
                    let values = vec![
                        Ready::new(1usize).await,
                        Ready::new(2usize).await,
                        3,
                    ];
                    let formatted = format!("{}", Ready::new(7usize).await);
                    let left = || PollFn::new(|cx| Poll::Ready(cx.work().remaining()));
                    let before = left().await;
                    let matched = match Ready::new((2usize, 3usize)).await {
                        (2, value) | (value, 3) if Ready::new(value).await == 2 => {
                            matches!(Ready::new(Some(3usize)).await, Some(3))
                        }
                        _ => false,
                    };
                    ::core::assert!(::core::matches!(
                        Ready::new((2usize, 3usize)).await,
                        (2, value) | (value, 3)
                            if vec![Ready::new(value).await; Ready::new(2usize).await] == [2, 2]
                    ));
                    assert_eq!(left().await + 3, before);
                    (values, formatted, matched)
                });
                {
                    let (values, text, matched) = app.drive((), macros).expect("macro arguments");
                    assert_eq!(values, [1, 2, 3]);
                    assert_eq!(text, "7");
                    assert!(matched);
                }

                let owned = fiber!('_, fibers => async move {
                    let ranking = Ranking;
                    let user = b"alice".to_vec();
                    match ranking.rank(user.clone()).await {
                        Ok(Some(rank)) => (user, rank),
                        Ok(None) | Err(()) => (user, 0),
                    }
                });
                let (user, rank) = app.drive((), owned).expect("cloned argument");
                assert_eq!(user.as_slice(), b"alice");
                assert_eq!(rank, 5);
            })
            .expect("application teardown");
        assert_eq!(Rc::strong_count(&retained), 1);
    })
}
