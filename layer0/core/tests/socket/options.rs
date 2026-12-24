use dope::socket::option;
use std::time;

#[test]
fn stuck() {
    use libc::socklen_t;
    use std::{env::consts::OS, io::Write as _, os::fd::AsRawFd as _};
    if OS != "linux" {
        return;
    }
    let (mut stream, _peer) = crate::accept(&option::Set::serve(None));
    stream.set_nonblocking(true).expect("nonblocking");
    let mut rest = &[0u8; 300_000][..];
    for _ in 0..4 {
        use std::thread::sleep;
        while !rest.is_empty() {
            match stream.write(rest) {
                Ok(0) => panic!("closed"),
                Ok(n) => rest = &rest[n..],
                Err(error) => {
                    use std::io::ErrorKind;
                    assert_eq!(error.kind(), ErrorKind::WouldBlock);
                    break;
                }
            }
        }
        sleep(time::Duration::from_millis(300));
    }
    const SO_MEMINFO: i32 = 55;
    let mut info = [0u32; 6];
    let mut size = size_of_val(&info) as socklen_t;
    // SAFETY: the six leading Linux socket counters fit the borrowed output.
    let code = unsafe {
        use libc::{SOL_SOCKET, getsockopt};
        getsockopt(
            stream.as_raw_fd(),
            SOL_SOCKET,
            SO_MEMINFO,
            info.as_mut_ptr().cast(),
            &mut size,
        )
    };
    assert_eq!(code, 0);
    assert_eq!(size as usize, size_of_val(&info));
    let [.., forward, queued] = info;
    let held = forward + queued;
    assert!(
        held < 64 * 1024 && !rest.is_empty() && rest.len() < 300_000,
        "held {held} bytes"
    );
}

#[test]
fn tune() {
    use dope::socket::option::Period;
    assert_eq!(
        Period::try_from(time::Duration::from_nanos(1)),
        Period::try_from(time::Duration::from_secs(1))
    );
    for actual in [
        time::Duration::ZERO,
        time::Duration::new(32_767, 1),
        time::Duration::MAX,
    ] {
        use dope::socket::option::Error;
        let maximum = time::Duration::from_secs(32_767);
        assert_eq!(Period::try_from(actual), Err(Error { actual, maximum }));
    }
    let most = Period::try_from(time::Duration::from_secs(32_767)).expect("kernel");
    crate::accept(&option::Set::serve(Some(most)));
}
