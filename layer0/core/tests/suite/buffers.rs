use dope_sys::ring;
use std::ptr;

struct Table {
    rows: ptr::NonNull<ring::raw::Buf>,
    tail: u16,
}

impl Table {
    fn give(&mut self, id: u16, buf: &mut [u8]) {
        // SAFETY: the port holds four rows and each buffer stays live until the port is dropped
        unsafe {
            use std::sync::atomic::{AtomicU16, Ordering};

            let base = self.rows.as_ptr();
            let at = base.add(usize::from(self.tail & 3));
            (*at).address = buf.as_mut_ptr() as u64;
            (*at).length = buf.len() as u32;
            (*at).id = id;
            self.tail += 1;
            AtomicU16::from_ptr(&raw mut (*base).tail).store(self.tail, Ordering::Release);
        }
    }
}

pub fn check<K: ring::raw::Kernel>() {
    use crate::{
        common::Setup,
        suite::{Rig, fixed},
    };
    use dope_sys::ring::{
        Depth,
        raw::{Entry, FIRST, MANY, RECV, RECVMSG, SELECT, TABLE},
    };
    use libc::{ENOBUFS, msghdr};
    use std::{io::Write as _, net::UdpSocket};

    let (ours, mut peer) = Setup::door().pair();
    let mut bufs = [[0u8; 256]; 3];
    let mut rig = Rig::<K>::open();
    rig.install::<1>(&ours);
    drop(ours);
    let mut table = Table {
        rows: rig
            .port
            .provide(7, Depth::fixed::<4>())
            .expect("provide four buffers"),
        tail: 0,
    };
    let pick = |word| Entry {
        flags: TABLE | SELECT,
        priority: FIRST,
        group: 7,
        ..fixed(RECV, 1, word)
    };
    rig.push(pick(1));
    peer.write_all(b"abc").expect("write pending bytes");
    let r = rig.next();
    assert_eq!((r.0, r.1, r.2 & 3), (1, -ENOBUFS, 0));
    let [x, y, z] = &mut bufs;
    table.give(5, x);
    rig.push(pick(2));
    let r = rig.next();
    assert_eq!((r.0, r.1, r.2 & 3, r.2 >> 16), (2, 3, 1, 5));
    table.give(6, y);
    rig.push(pick(3));
    rig.quiet();
    drop(peer);
    let r = rig.next();
    assert_eq!((r.0, r.1, r.2 & 3), (3, 0, 0));
    let (inbox, sender) = (
        UdpSocket::bind("127.0.0.1:0").expect("bind datagram receiver"),
        UdpSocket::bind("127.0.0.1:0").expect("bind datagram sender"),
    );
    table.give(4, z);
    rig.install::<2>(&inbox);
    // SAFETY: zero lengths and null pointers describe an empty message header
    let mut head: msghdr = unsafe {
        use std::mem::zeroed;
        zeroed()
    };
    head.msg_namelen = 28;
    rig.push(Entry {
        flags: TABLE | SELECT,
        priority: MANY,
        group: 7,
        address: &raw const head as u64,
        length: 1,
        ..fixed(RECVMSG, 2, 4)
    });
    rig.quiet();
    for text in [&b"one"[..], b"three", b"lost"] {
        sender
            .send_to(text, inbox.local_addr().expect("receiver address"))
            .expect("send datagram");
    }
    for (id, len) in [(6, 3), (4, 5)] {
        let r = rig.next();
        assert_eq!((r.0, r.1, r.2 & 3, r.2 >> 16), (4, 44 + len, 3, id));
    }
    let r = rig.next();
    assert_eq!((r.0, r.1, r.2 & 3), (4, -ENOBUFS, 0));
    drop(rig);
    assert_eq!(&bufs[1][44..47], b"one");
    assert_eq!(&bufs[2][44..49], b"three");
    assert_eq!(
        u32::from_ne_bytes(bufs[2][8..12].try_into().expect("four-byte message length")),
        5
    );
}
