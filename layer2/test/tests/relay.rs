use std::{
    io::{self, Read as _, Write as _},
    time,
};

fn talk(relay: &dope_test::Relay) -> io::Result<Vec<u8>> {
    use std::net::TcpStream;
    let mut peer = TcpStream::connect(("127.0.0.1", relay.port))?;
    peer.set_read_timeout(Some(time::Duration::from_secs(10)))?;
    peer.write_all(b"question")?;
    let mut all = Vec::new();
    let mut bytes = [0; 16];
    while all.len() < 8 {
        match peer.read(&mut bytes) {
            Ok(count @ 1..) => all.extend_from_slice(&bytes[..count]),
            _ => break,
        }
    }
    Ok(all)
}

#[test]
fn relay() -> io::Result<()> {
    use std::{
        net::TcpListener,
        thread::{self, spawn},
    };
    let door = TcpListener::bind(("127.0.0.1", 0))?;
    let port = door.local_addr()?.port();
    let server = spawn(move || {
        [(); 4].map(|()| {
            let mut peer = door.accept().expect("peer").0;
            let mut all = Vec::new();
            let mut bytes = [0; 16];
            while let Ok(count @ 1..) = peer.read(&mut bytes) {
                all.extend_from_slice(&bytes[..count]);
                if all.len() == 8 {
                    peer.write_all(b"response").expect("answer");
                }
            }
            all.len()
        })
    });
    let relay = dope_test::Relay::start(port)?;
    assert_eq!(talk(&relay)?, b"response");
    assert_eq!(relay.counts(), (8, 8));
    relay.up(3);
    assert_eq!(talk(&relay)?, b"");
    relay.open();
    relay.down(5);
    assert_eq!(talk(&relay)?, b"respo");
    relay.open();
    relay.hold(7);
    let end = thread::scope(|scope| {
        let held = scope.spawn(|| talk(&relay));
        while relay.counts().0 != 7 {
            use std::thread::park_timeout;
            park_timeout(time::Duration::from_millis(1));
        }
        assert_eq!(relay.came(), 8);
        assert!(!held.is_finished());
        relay.open();
        held.join().expect("talk")
    });
    assert_eq!(end?, b"");
    assert_eq!(server.join().expect("server"), [8, 3, 8, 7]);
    Ok(())
}
