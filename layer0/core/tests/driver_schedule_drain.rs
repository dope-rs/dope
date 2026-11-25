use std::pin;

use dope_core::driver::{
    schedule::{
        self, app,
        ready::{
            task,
            task::{raw, topology},
        },
    },
};

use crate::common::{
    driver::{Scoped as _, support::Targets as _, task::Index},
    rt::{Runtime, finish},
};

pub mod common;

#[test]
fn drain_carries_admission() {
    let mut reported = false;
    Runtime::quic::<2, 8>().with_scope(
        |scope| {
            let driver = scope.context().driver_ref();
            let slot = driver
                .ready()
                .make_slot(driver.target())
                .expect("root slot");
            let parent = task::Parent::from(slot.target());
            let ready = pin::pin!(topology::Slot::new());
            // SAFETY: the admitted parent and pinned topology remain live until binding drop.
            let binding = unsafe {
                raw::Root::bind(
                    parent.try_admit().expect("task slot"),
                    ready.try_attach(parent, Index(0)).expect("topology"),
                )
            };
            binding.poll().1.wake();
            scope.run_turn(|_, turn| {
                let work = turn.turn().app();
                let mut drain = ready.drain().expect("ready drain");
                let _permit = match drain.next(work) {
                    app::Next::Item(_, permit) => Some(permit),
                    _ => None,
                }
                .expect("admission");
                assert_eq!(work.remaining(), schedule::LIMIT - 1);
                assert!(matches!(drain.next(work), app::Next::Empty));
                assert_eq!(work.remaining(), schedule::LIMIT - 1);
                drop(drain);
                binding.poll().1.wake();
                while work.permit().is_some() {}
                let mut drain = ready.drain().expect("next drain");
                assert!(matches!(
                    drain.next(work),
                    app::Next::Exhausted(_)
                ));
                assert!(drain.peek().is_some());
            });
            scope.run_turn(|_, turn| {
                let mut drain = ready.drain().expect("retained candidate");
                let _permit = match drain.next(turn.turn().app()) {
                    app::Next::Item(_, permit) => Some(permit),
                    _ => None,
                }
                .expect("retained admission");
            });
        },
        |_| reported = true,
        finish,
    );
    assert!(!reported);
}
