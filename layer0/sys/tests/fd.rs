use std::{io, os::fd::AsFd as _};

#[test]
fn append() {
    use dope_sys::fd::Read;
    use std::io::Write as _;
    let (reader, mut writer) = io::pipe().expect("pipe");
    writer.write_all(b"abcdef").expect("write");
    let mut bytes = Vec::with_capacity(8);
    bytes.push(b'>');
    let mut read = |limit| Read::append(reader.as_fd(), &mut bytes, limit, None).expect("read");
    assert_eq!((read(4), read(100)), (4, 2));
    drop(writer);
    assert_eq!(read(100), 0);
    assert_eq!(bytes, b">abcdef");
}

#[test]
fn offset() {
    use dope_sys::fd::Offset;
    let maximum = i64::MAX as u64;
    for good in [0, maximum] {
        assert!(Offset::new(good).is_ok());
    }
    for actual in [maximum + 1, u64::MAX] {
        use dope_sys::fd::Overflow;
        assert_eq!(Offset::new(actual), Err(Overflow { actual, maximum }));
    }
    assert_eq!(Ok(Offset::after(b"ab")), Offset::new(2));
}

#[test]
fn indices() {
    use dope_sys::fd::Write;
    let (first, closed) = io::pipe().expect("first pipe");
    let (second, sender) = io::pipe().expect("second pipe");
    let wait = |ms| {
        use dope_sys::fd::poll::Entry;
        use std::time::Duration;
        let mut set = [&first, &second].map(|pipe| Entry::readable(pipe.as_fd()));
        let count = Entry::wait(&mut set, Some(Duration::from_millis(ms))).expect("poll");
        count.map_or(0, usize::from)
    };
    assert_eq!((wait(0), wait(1)), (0, 0));
    drop(closed);
    assert_eq!(wait(0), 1);
    Write::write(sender.as_fd(), &mut [1].as_slice()).expect("second notification");
    assert_eq!(wait(0), 2);
}
