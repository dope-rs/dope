#[test]
fn stopped() {
    use dope_sys::ring::{
        Depth, Plan,
        raw::{Entry, Port, READ, Until},
    };
    use native::Engine;
    use std::{
        io::pipe,
        num::NonZeroU32,
        os::fd::AsRawFd as _,
        process::Command,
        time::{Duration, Instant},
    };

    let (reader, writer) = pipe().expect("pipe");
    let mut byte = 0u8;
    let mut port = Port::<Engine>::open(&Plan {
        entries: Depth::fixed::<1>(),
        returns: Depth::fixed::<1>(),
        files: NonZeroU32::MIN,
    })
    .expect("open");
    let read = Entry {
        offset: u64::MAX,
        address: (&raw mut byte).expose_provenance() as u64,
        length: 1,
        word: 7,
        ..Entry::new(READ, reader.as_raw_fd())
    };
    // SAFETY: one free place and a live byte lent until completion or close
    unsafe { port.entries().push(read) };
    let start = Instant::now();
    let mut child = Command::new("sh")
        .args([
            "-ec",
            "for sig in STOP CONT STOP CONT; do sleep 0.05; kill -$sig $PPID; done; sleep 0.05; printf x",
        ])
        .stdout(writer)
        .spawn()
        .expect("spawn");
    let row = loop {
        port.enter(Until::Event);
        if let Some(head) = port.batch(0).front() {
            break head.take().0;
        }
    };
    let elapsed = start.elapsed();
    assert!(child.wait().expect("wait").success());
    assert_eq!((row.word, row.value, byte), (read.word, 1, b'x'));
    assert!(elapsed >= Duration::from_millis(200));
    port.enter(Until::Commit);
    assert!(port.batch(0).front().is_none());
}
