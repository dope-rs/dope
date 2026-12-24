use dope_sys::ring;

pub fn check<K: ring::raw::Kernel>() {
    use crate::{
        common::Setup,
        suite::{Rig, dial, fixed, recv},
    };
    use dope_sys::{
        ring::raw::{Entry, SHUTDOWN},
        socket::{Domain, addr::Internet, option::Values},
    };
    use libc::{ECONNREFUSED, SHUT_WR, SOCK_STREAM};
    use std::{
        io::{Read as _, Write as _},
        net::{SocketAddr, TcpStream},
        num::NonZeroU32,
    };

    let Setup { listener, at: to } = Setup::door();
    let mut rig = Rig::<K>::open();
    rig.install::<1>(&listener);
    let mut peers = [([0u8; 28], 28u32); 2];
    for (slot, peer) in [2, 3].into_iter().zip(&mut peers) {
        use dope_sys::ring::raw::ACCEPT;

        rig.push(Entry {
            index: slot + 1,
            address: peer.0.as_mut_ptr() as u64,
            offset: &raw mut peer.1 as u64,
            ..fixed(ACCEPT, 1, slot as u64)
        });
    }
    rig.quiet();
    let mut one = TcpStream::connect(to).expect("connect first client");
    let r = rig.next();
    assert_eq!((r.0, r.1), (2, 0));
    let mut two = TcpStream::connect(to).expect("connect second client");
    let r = rig.next();
    assert_eq!((r.0, r.1), (3, 0));
    assert_eq!(
        (peers[1].1, &peers[1].0[2..4]),
        (
            16,
            &two.local_addr()
                .expect("second client address")
                .port()
                .to_be_bytes()[..]
        )
    );
    let (mut a, mut b) = ([0u8; 4], [0u8; 4]);
    rig.push(recv(2, &mut a, 22));
    rig.push(recv(3, &mut b, 23));
    two.write_all(b"2").expect("write second byte");
    let r = rig.next();
    assert_eq!((r.0, r.1), (23, 1));
    one.write_all(b"1").expect("write first byte");
    let r = rig.next();
    assert_eq!((r.0, r.1), (22, 1));
    rig.push(Entry {
        length: SHUT_WR as u32,
        ..fixed(SHUTDOWN, 2, 24)
    });
    let r = rig.next();
    assert_eq!((r.0, r.1), (24, 0));
    assert_eq!(one.read(&mut [0; 1]).expect("observe half-close"), 0);
    let socket = Domain::Inet4.open(SOCK_STREAM, 0).expect("open TCP socket");
    rig.install::<4>(&socket);
    drop(socket);
    let at = Internet::from(&to);
    rig.push(dial(&at.as_addr(), 4, 25));
    let r = rig.next();
    assert_eq!((r.0, r.1), (25, 0));
    let mut c = [0u8; 4];
    listener
        .set_nonblocking(false)
        .expect("restore blocking listener");
    let mut served = listener.accept().expect("accept dial").0;
    served.write_all(b"ok").expect("write accepted reply");
    rig.push(recv(4, &mut c, 26));
    let r = rig.next();
    assert_eq!((r.0, r.1), (26, 2));
    let own = NonZeroU32::new(6).expect("place");
    let plain = Values {
        unsent: None,
        alive: None,
        room: None,
    };
    let made = rig.port.socket(own, Domain::Inet4, &plain);
    made.expect("a socket of the ring's own making");
    rig.push(dial(&at.as_addr(), 6, 28));
    let r = rig.next();
    assert_eq!((r.0, r.1), (28, 0));
    let refused = Internet::from(&SocketAddr::from(([127, 0, 0, 1], 1)));
    let socket = Domain::Inet4.open(SOCK_STREAM, 0).expect("open TCP socket");
    rig.install::<5>(&socket);
    rig.push(dial(&refused.as_addr(), 5, 27));
    let r = rig.next();
    assert_eq!((r.0, r.1), (27, -ECONNREFUSED));
}
