use dope_sys::ring;
use dope_test::play;

const SLOT: i32 = 1;

struct Wire {
    net: play::Net,
    port: ring::raw::Port<play::Engine>,
}

impl Wire {
    fn new() -> Self {
        use dope_sys::ring::Plan;
        use std::num::NonZeroU32;
        let net = play::Net::new();
        let port = ring::raw::Port::open(&Plan {
            entries: ring::Depth::fixed::<4>(),
            returns: ring::Depth::fixed::<8>(),
            files: NonZeroU32::new(4).expect("files"),
        });
        Self {
            net,
            port: port.expect("port"),
        }
    }

    fn push(&mut self, entry: ring::raw::Entry) {
        // SAFETY: every test keeps the memory of its entries until the return is read
        unsafe { self.port.entries().push(entry) };
        self.enter();
    }

    fn enter(&mut self) {
        use dope_sys::ring::raw::Until;
        self.port.enter(Until::Commit);
    }

    fn value(&mut self) -> Option<i32> {
        self.enter();
        let mut batch = self.port.batch(0);
        batch.front().map(|head| head.take().0.value)
    }
}

/// an entry on a place of the table
fn placed(code: u8) -> ring::raw::Entry {
    ring::raw::Entry {
        flags: ring::raw::TABLE,
        ..ring::raw::Entry::new(code, SLOT)
    }
}

fn address<T>(value: &T) -> u64 {
    use std::ptr::from_ref;
    from_ref(value).expose_provenance() as u64
}

fn send(bytes: &[u8], options: i32) -> ring::raw::Entry {
    use dope_sys::ring::raw::SEND;
    ring::raw::Entry {
        address: bytes.as_ptr().expose_provenance() as u64,
        length: bytes.len() as u32,
        options: options.cast_unsigned(),
        ..placed(SEND)
    }
}

#[test]
fn now() {
    for late in [false, true] {
        use libc::EAGAIN;
        let mut wire = Wire::new();
        if late {
            wire.net.late();
        }
        wire.net.at(1).space(Some(3));
        wire.push(send(b"hello", libc::MSG_DONTWAIT));
        assert_eq!(wire.value(), Some(3));
        wire.push(send(b"lo", libc::MSG_DONTWAIT));
        assert_eq!(wire.value(), Some(-EAGAIN));
        wire.net.at(1).space(None);
        wire.push(send(b"lo", libc::MSG_DONTWAIT));
        assert_eq!(wire.value(), Some(2));
        assert_eq!(
            (wire.net.at(1).got(), wire.net.at(1).got()),
            (b"hello".to_vec(), vec![])
        );
        assert_eq!(wire.net.log(), [play::What::Now; 3]);
        assert_eq!(wire.net.count(), 0);
    }
}

fn parts<const N: usize>(parts: [&'static [u8]; N]) -> [libc::iovec; N] {
    parts.map(|part| libc::iovec {
        iov_base: part.as_ptr().cast_mut().cast(),
        iov_len: part.len(),
    })
}

fn message(parts: &mut [libc::iovec]) -> libc::msghdr {
    // SAFETY: a header of zeroes is empty
    let mut head: libc::msghdr = unsafe {
        use std::mem::zeroed;
        zeroed()
    };
    head.msg_iov = parts.as_mut_ptr();
    head.msg_iovlen = parts.len() as _;
    head
}

#[test]
fn haul() {
    let mut wire = Wire::new();
    let mut parts = parts([b"head", b" and body"]);
    let head = message(&mut parts);
    let entry = ring::raw::Entry {
        address: address(&head),
        length: 1,
        ..placed(ring::raw::SENDMSG)
    };
    wire.push(entry);
    assert_eq!(wire.value(), None);
    let held = wire.net.at(1).peek(play::What::Send).expect("flying");
    assert_eq!(held.bytes, b"head and body");
    assert_eq!(wire.net.at(1).sent(6), b"head a");
    assert_eq!(wire.value(), Some(6));
    wire.push(ring::raw::Entry {
        options: libc::MSG_DONTWAIT.cast_unsigned(),
        ..entry
    });
    assert_eq!(wire.value(), Some(13));
    assert_eq!(wire.net.at(1).got(), b"head and body");
}

#[test]
fn pick() {
    use dope_sys::ring::raw::RECV;
    let mut wire = Wire::new();
    let mut pages = [[0_u8; 8]; 2];
    let table = wire.port.provide(5, ring::Depth::fixed::<2>());
    let table = table.expect("table").as_ptr();
    for (id, page) in pages.iter_mut().enumerate() {
        // SAFETY: two rows of the table, then its tail
        unsafe {
            let row = table.add(id);
            (*row).address = page.as_mut_ptr().expose_provenance() as u64;
            (*row).length = 8;
            (*row).id = id as u16;
            (*table).tail = id as u16 + 1;
        }
    }
    let pick = |length| ring::raw::Entry {
        length,
        group: 5,
        flags: ring::raw::SELECT | ring::raw::TABLE,
        ..placed(RECV)
    };
    for (most, room) in [(5, 5), (0, 8), (0, 0)] {
        wire.push(pick(most));
        assert_eq!(wire.net.at(1).room(), room);
        wire.net.at(1).bytes(&b"abcdefgh"[..room.max(1)]);
        let want = if room == 0 {
            use libc::ENOBUFS;
            -ENOBUFS
        } else {
            room as i32
        };
        assert_eq!(wire.value(), Some(want));
    }
    wire.push(pick(0));
    wire.net.at(1).bytes(b"");
    assert_eq!(wire.value(), Some(0), "an end needs no page");
    assert_eq!(&pages, &[*b"abcde\0\0\0", *b"abcdefgh"]);
}

#[test]
fn reset() {
    use dope_sys::ring::raw::{CONNECT, SILENT};
    let mut wire = Wire::new();
    let blank = [0_u8; 16];
    wire.push(ring::raw::Entry {
        address: address(&blank),
        offset: 16,
        flags: SILENT | ring::raw::TABLE,
        ..placed(CONNECT)
    });
    assert_eq!(wire.value(), None);
    assert_eq!(
        (wire.net.log(), wire.net.count()),
        (vec![play::What::Reset], 0)
    );
}

#[test]
fn packets() {
    use dope_sys::{
        ring::{HEAD, raw::RECVMSG},
        socket::addr::Internet,
    };
    use libc::{MSG_TRUNC, socklen_t};
    use std::net::SocketAddr;
    let mut wire = Wire::new();
    let peer = Internet::from(&SocketAddr::from(([192, 0, 2, 1], 53)));
    let name = peer.as_addr();
    let mut parts = parts([b"one", b"two"]);
    let mut head = message(&mut parts);
    head.msg_name = name.as_bytes().as_ptr().cast_mut().cast();
    head.msg_namelen = name.as_bytes().len() as socklen_t;
    let entry = ring::raw::Entry {
        address: address(&head),
        length: 1,
        ..placed(ring::raw::SENDMSG)
    };
    wire.push(entry);
    wire.push(entry);
    assert!(wire.net.at(1).is_flying(play::What::Packets));
    let batch = wire.net.mail(1).batch(1, Some(5));
    assert_eq!((batch.to, batch.parts), (peer, 2));
    let bytes: Vec<_> = batch.packets.into_iter().map(|(_, bytes)| bytes).collect();
    assert_eq!(bytes, [b"one", b"two"]);
    assert_eq!(wire.value(), Some(-5));
    wire.net.mail(1).batch(0, None);
    assert_eq!(wire.value(), Some(6));

    let mut page = vec![0_u8; HEAD + 3];
    let table = wire.port.provide(5, ring::Depth::fixed::<1>());
    let table = table.expect("table").as_ptr();
    // SAFETY: the one row of the table
    unsafe {
        (*table).address = page.as_mut_ptr().expose_provenance() as u64;
        (*table).length = page.len() as u32;
        (*table).tail = 1;
    }
    wire.push(ring::raw::Entry {
        length: 1,
        group: 5,
        flags: ring::raw::SELECT | ring::raw::TABLE,
        ..placed(RECVMSG)
    });
    let at = wire.net.mail(1).packet(Some(peer), b"four!");
    assert_eq!(at, page.as_ptr().addr() + HEAD);
    assert_eq!(wire.value(), Some(HEAD as i32 + 3));
    assert_eq!(&page[HEAD..], b"fou");
    let words: Vec<_> = page[..16].chunks(4).collect();
    assert_eq!(words[2], 5_u32.to_ne_bytes());
    assert_eq!(words[3], (MSG_TRUNC as u32).to_ne_bytes());
    assert!(wire.net.at(1).is_flying(play::What::Listen), "it goes on");
}
