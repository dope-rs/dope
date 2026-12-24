use dope_sys::ring;
use std::num;

fn plan(files: u32) -> ring::Plan {
    use dope_sys::ring::Depth;
    ring::Plan {
        entries: Depth::fixed::<8>(),
        returns: Depth::fixed::<16>(),
        files: num::NonZeroU32::new(files).expect("files"),
    }
}

#[test]
fn round() {
    use native::Sleep;
    trip::<native::Engine>();
    trip::<native::Polled<native::Look>>();
    trip::<native::Polled<Sleep>>();
}

fn trip<K: ring::raw::Kernel>() {
    use dope_sys::ring::raw::{Entry, POLL, TABLE, Until};
    use libc::POLLIN;
    use std::{io::pipe, os::fd::AsFd as _};
    let mut port = ring::raw::Port::<K>::open(&plan(4)).expect("open");
    let (reader, writer) = pipe().expect("pipe");
    port.install(num::NonZeroU32::MIN, reader.as_fd())
        .expect("place");
    let poll = Entry {
        flags: TABLE,
        options: POLLIN as u32,
        word: 5,
        ..Entry::new(POLL, 1)
    };
    // SAFETY: a free place and an entry that lends nothing
    unsafe { port.entries().push(poll) };
    port.enter(Until::Commit);
    port.flush();
    assert_eq!(port.room(), 8);
    port.enter(Until::Commit);
    assert!(port.batch(0).front().is_none());
    drop(writer);
    port.enter(Until::Event);
    let word = port.batch(0).front().map(|head| head.as_ref().word);
    assert_eq!(word, Some(5));
}

#[test]
fn refuse() {
    most::<native::Engine>();
    most::<native::Polled<native::Look>>();
}

fn most<K: ring::raw::Kernel>() {
    use dope_sys::ring::Refuse;
    let most = ring::raw::Port::<K>::open(&plan(u32::MAX)).err();
    assert!(matches!(most, Some(Refuse::Files(_))), "{most:?}");
    drop(ring::raw::Port::<K>::open(&plan(2)).expect("open"));
}
