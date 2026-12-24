use std::io;

#[test]
fn http() -> io::Result<()> {
    let wire = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\na\r\n0123456789\r\n0\r\n\r\n\
        HTTP/1.1 304 Same\r\nContent-Length: 9\r\n\r\n\
        HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok\
        HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n\
        HTTP/1.1 502 Bad\r\nX-Name:  a b \r\n\r\nto the end";
    let mut peer = wire.as_slice();
    for (status, body, is_bare) in [
        (200, "abc0123456789", false),
        (304, "", false),
        (200, "ok", false),
        (200, "", true),
        (502, "to the end", false),
    ] {
        let answer = dope_test::http::Answer::read(&mut peer, is_bare)?;
        answer.check(status, body.as_bytes());
        let name = (status == 502).then_some("a b");
        assert_eq!(answer.head.field("x-name"), name);
        assert!(answer.head.0.ends_with("\r\n\r\n"));
    }
    assert!(peer.is_empty());
    for bad in [
        "HTTP/1.1 200 OK\r\n",
        "HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\no",
    ] {
        use std::io::ErrorKind;
        let read = dope_test::http::Answer::last(bad.as_bytes());
        let cause = read.map(|_answer| ()).map_err(|cause| cause.kind());
        assert_eq!(cause, Err(ErrorKind::UnexpectedEof));
    }
    Ok(())
}

#[test]
fn send() -> io::Result<()> {
    use std::{
        io::{Read as _, Write as _},
        os::unix::net::UnixStream,
    };
    let (mut near, mut far) = UnixStream::pair()?;
    far.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")?;
    dope_test::http::Answer::send(&mut near, "POST /a", "X: 1\r\n", b"body")?.check(200, b"ok");
    drop(near);
    let mut said = String::new();
    far.read_to_string(&mut said)?;
    assert_eq!(
        said,
        "POST /a HTTP/1.1\r\nHost: a\r\nContent-Length: 4\r\nX: 1\r\n\r\nbody"
    );
    let chunks = dope_test::http::Answer::chunks(b"0123456789", 4);
    assert_eq!(chunks, b"4\r\n0123\r\n4\r\n4567\r\n2\r\n89\r\n0\r\n\r\n");
    for (head, status) in [
        (&b"\x88"[..], 200),
        (b"\x8e\x0f", 500),
        (b"\x08\x03401\x88", 401),
        (b"\x48\x03503", 503),
    ] {
        assert_eq!(dope_test::http2::Peer::status(head)?, status);
    }
    assert!(dope_test::http2::Peer::status(b"\x82").is_err());
    Ok(())
}

#[test]
fn ws() -> io::Result<()> {
    for size in [0, 1, 125, 126, 65535, 65536] {
        let body: Vec<u8> = (0..size).map(|at: usize| at as u8).collect();
        for mask in [None, Some([1, 2, 3, 200])] {
            use dope_test::ws::Frame;
            let wire = Frame::wire(0x82, &body, mask);
            let more = match size {
                0..126 => 2,
                126..65536 => 4,
                _ => 10,
            };
            assert_eq!(wire.len(), more + size + mask.map_or(0, |mask| mask.len()));
            let frame = Frame::read(&mut wire.as_slice())?;
            assert_eq!((frame.code, frame.mask), (0x82, mask));
            assert_eq!(frame.body, body);
        }
    }
    Ok(())
}

#[test]
fn brotli() -> io::Result<()> {
    use dope_test::Brotli;
    let text: String = (0..12).map(|n| format!("line {n} of a text\n")).collect();
    let others = [
        &b"\xa2\x19\x00\x00\x50\x55\x55\x55\xfd\xdf\xe5\x72\xe2\xc3\x51\x44\x54\x44\x97\xdb\
            \x51\x0f\xa2\x00\x0a\xa0\xa0\x7a\x91\x83\x0e\xc0\xc1\x58\x10\x89\x49\x62\x80\x3b\
            \x6d\x42\x7f\xf6\x0d\x30\xde\xc2\x44\xc6\x4f\x52\x48\x4a\x21\xa5\x92\xb2\x90\xd2\
            \x48\xe9\xa4\xac\xa4\x6c\xa4\xec\xa4\x1c\xa6\x11\xcb\x35\x08\x05"[..],
        b"\xa2\x19\x00\x80\x98\xdb\xa8\xaf\xa4\x0b\x71\x9f\x5f\x8b\x86\x09\x82\x68\x59\xb0\
            \x95\x08\x66\x99\x85\x66\x41\x69\xff\xec\x1b\x60\xbc\x85\x89\x8c\x9f\x14\x29\x54\
            \x1a\x9d\x85\x95\x8d\x9d\x63\xc8\x6e\x00",
    ];
    for wire in others {
        assert_eq!(Brotli::new(wire).text()?, text.as_bytes());
        for end in 0..wire.len() {
            assert!(Brotli::new(&wire[..end]).text().is_err());
        }
    }
    let plain = [
        0x20, 0, 0x10, b'a', b'b', b'c', 0x08, 0, 0x08, b'd', b'e', 3,
    ];
    assert_eq!(Brotli::new(&plain).text()?, b"abcde");
    assert!(Brotli::new(&[6]).text()?.is_empty());
    Ok(())
}

#[test]
fn http2() -> io::Result<()> {
    use std::{
        io::{Error, Write as _},
        net::{TcpListener, TcpStream},
        thread::spawn,
    };
    let door = TcpListener::bind(("127.0.0.1", 0))?;
    let addr = door.local_addr()?;
    let server = spawn(move || -> io::Result<Vec<u8>> {
        use std::io::Read as _;
        let (mut peer, _) = door.accept()?;
        let mut said = vec![0; dope_test::http2::Peer::PREFACE.len() + 9];
        peer.read_exact(&mut said)?;
        for (kind, bits, body) in [(4, 0, vec![0; 6]), (8, 0, vec![0; 4]), (4, 1, vec![])] {
            peer.write_all(&dope_test::http2::Peer::frame(kind, bits, 0, &body))?;
        }
        said.resize(said.len() + 9 + 9 + 14, 0);
        peer.read_exact(&mut said[33..])?;
        peer.write_all(&dope_test::http2::Peer::frame(0, 1, 1, b"body"))?;
        Ok(said)
    });
    let mut peer = dope_test::http2::Peer::open(TcpStream::connect(addr)?)?;
    let field = dope_test::http2::Peer::field("te", "x");
    let head = dope_test::http2::Peer::head(1, 2, "/", &field, true);
    peer.0.write_all(&head)?;
    assert_eq!(peer.take(0, 1, 1)?, b"body");
    let said = server
        .join()
        .map_err(|_panic| Error::other("the server"))??;
    assert_eq!(said[..24], *dope_test::http2::Peer::PREFACE);
    assert_eq!(said[33..42], dope_test::http2::Peer::frame(4, 1, 0, b""));
    assert_eq!(said[42..], head);
    Ok(())
}

#[test]
fn http3() -> io::Result<()> {
    use dope_test::http3::Frame;
    let te = Frame::field("te", "x");
    let expect = Frame::field("expected", "y");
    let head = Frame::head(17, "/a", &[te, expect].concat());
    assert_eq!(
        head,
        b"\x01\x1c\0\0\xd1\xd7\x51\x02/a\x50\x01a\x22te\x01x\x27\x01expected\x01y"
    );
    for size in [0, 63, 64, 16383, 16384] {
        let body = vec![7; size];
        let wire = Frame::wire(33, &body);
        let more = [2, 3, 5][usize::from(size > 63) + usize::from(size > 16383)];
        assert_eq!(wire.len(), more + size);
        assert_eq!(Frame::read(&mut &wire[..])?, Frame { kind: 33, body });
    }
    let interim = b"\x01\x04\0\0\xff\0";
    for (block, status) in [
        (&b"\0\0\xd9\xc4"[..], 200),
        (b"\0\0\xff\x01", 204),
        (b"\0\0\x5f\x0a\x03405\xc4", 405),
    ] {
        use dope_test::http3::Answer;
        let head = [&interim[..], &Frame::wire(1, block)].concat();
        let parts = vec![b"ab".to_vec(), b"c".to_vec()];
        let wire = [&head[..], b"\0\x02ab\0\x01c"].concat();
        assert_eq!(Answer::read(&wire)?, Answer { status, parts });
        assert!(Answer::read(&wire[..wire.len() - 1]).is_err());
        assert!(Answer::read(&[&head[..], interim].concat()).is_err());
    }
    Ok(())
}
