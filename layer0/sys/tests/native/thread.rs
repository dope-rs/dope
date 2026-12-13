use std::{cell::Cell, fs::File, io::Write as _, num::NonZero};

use crate::common::thread::{Order, Owned, STACK, write};
use dope_sys::{
    Errno,
    thread::{Builder, Error, Join, STACK_MIN},
};

#[test]
fn destruction_joins() {
    let minimum = NonZero::new(STACK_MIN).expect("native stack minimum");
    let invalid = Err(Error::Attributes(Errno::INVALID_ARGUMENT));
    let mut file = File::open("/dev/null").expect("read only");
    assert!(matches!(file.write(b"x"), Err(e) if e.raw_os_error() == Some(libc::EBADF)));
    assert_eq!(Errno::try_from(libc::EINTR), Ok(Errno::INTERRUPTED));
    for (stack, expected) in [(NonZero::<usize>::MIN, invalid), (minimum, Ok(()))] {
        let mut done = false;
        let mut drops = 0;
        let owned = Owned(&mut drops);
        let task = || {
            done = true;
            owned
        };
        let result = Join::scope(task, stack, |_| {});
        assert_eq!((result, done, drops), (expected, expected.is_ok(), 1));
    }
}

#[test]
fn joins_ordered_outputs() {
    let mut first = 0;
    let mut second = 0;
    let mut builder = Builder::try_new(2).expect("worker storage");
    for (target, value, parent) in [(&mut first, 7, 10), (&mut second, 9, 20)] {
        builder
            .try_push(write(target, value), parent)
            .expect("task");
    }
    let result = builder.scope(|mut workers| {
        assert_eq!(workers.parents_mut().len(), 0);
        workers.start(STACK).expect("start workers");
        workers.start(STACK).expect("already started");
        assert_eq!(workers.parents_mut().len(), 2);
        for parent in workers.parents_mut() {
            *parent += 1;
        }
        let mut finished = workers.finish();
        (finished.next(), finished.next(), finished.next())
    });
    assert_eq!(result, (Some((11, 7)), Some((21, 9)), None));
    assert_eq!((first, second), (7, 9));
}

#[test]
fn drops_unstarted_in_order() {
    let order = Cell::new(0);
    let mut builder = Builder::<_, (), _>::try_new(2).expect("worker storage");
    for (task, parent) in [(1, 2), (3, 4)] {
        builder
            .try_push(Order(&order, task), Order(&order, parent))
            .expect("task and parent");
    }
    drop(builder);
    assert_eq!(order.get(), 1234);
}

#[test]
fn failed_start_drops_input() {
    let mut drops = 0;
    let mut builder = Builder::try_new(1).expect("worker storage");
    builder.try_push(Owned(&mut drops), 13).expect("task");
    builder.scope(|mut workers| {
        assert_eq!(
            workers.start(NonZero::<usize>::MIN),
            Err((&13, Error::Attributes(Errno::INVALID_ARGUMENT)))
        );
    });
    assert_eq!(drops, 1);
}

#[test]
fn early_return_joins() {
    let mut result = 0;
    let mut builder = Builder::try_new(1).expect("worker storage");
    builder.try_push(write(&mut result, 17), ()).expect("task");
    let returned = builder.scope(|mut workers| {
        workers.start(STACK).expect("start worker");
        Err::<(), _>("controller")
    });
    assert_eq!(returned, Err("controller"));
    assert_eq!(result, 17);
}

#[test]
fn drops_uncollected() {
    for take in [false, true] {
        let mut counts = [0; 2];
        let mut builder = Builder::try_new(counts.len()).expect("worker storage");
        for drops in &mut counts {
            builder.try_push(Owned(drops), ()).expect("task");
        }
        let output = builder.scope(|mut workers| {
            workers.start(STACK).expect("start workers");
            if take {
                Some(workers.finish().next().expect("first output"))
            } else {
                None
            }
        });
        drop(output);
        assert_eq!(counts, [1, 1], "yield first: {take}");
    }
}
