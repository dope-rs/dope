use crate::peer;
use dope::wake;
use dope_manifold::io;

#[test]
fn early() {
    use rustls::client::Resumption;
    use std::io::Write;
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    for (count, size) in [
        (1, 500),
        (8, 500),
        (11, 1400),
        (1, 9000),
        (1, 16000),
        (200, 1),
    ] {
        use crate::shake;
        use rustls::Connection;
        let mut pair = peer::Pair::aes();
        pair.client.resumption = Resumption::in_memory_sessions(8);
        pair.client.enable_early_data = true;
        let ours = pair.server.clone();
        pair.server.max_early_data_size = 16384;
        shake(
            pair.server.clone().into(),
            pair.client.clone().into(),
            "localhost",
        )
        .expect("ticket");
        pair.server = ours;
        let mut host = pair.host(Some(&line));
        let mut row = crate::Accept::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
        let Connection::Client(mut conn) = pair.peer(false) else {
            panic!("client")
        };
        let mut data = conn.early_data().expect("a ticket for early data");
        for _ in 0..count {
            assert_eq!(data.write(&vec![7; size]).expect("early"), size);
        }
        let mut conn = Connection::from(conn);
        row.shake(&mut host, &mut conn);
        conn.writer().write_all(b"late").expect("data");
        row.wire.input.land(&peer::send(&mut conn));
        assert_eq!(row.step(&mut host), io::Step::Rest, "{count} of {size}");
        assert_eq!(row.plan.seen.data, b"late");
    }
}

#[test]
fn bounds() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let pair = peer::Pair::aes();
    for (first, next, most) in [
        (
            &[22, 3, 1, 0, 4, 1, 0, 255, 255][..],
            &[22, 3, 1, 0, 0][..],
            0,
        ),
        (
            &[22, 3, 1, 0, 4, 1, 0, 255, 255],
            &[22, 3, 1, 0, 1, 7],
            11_000,
        ),
        (&[22, 3, 1, 0, 4, 1, 1, 0, 0], &[22, 3, 1, 0, 1, 7], 0),
        (&[22, 3, 1, 0, 1, 1], &[22, 3, 1, 0, 1, 0], 11_000),
    ] {
        use dope_tls::Error;
        let mut host = pair.host(Some(&line));
        let mut row = crate::Accept::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
        let mut count = 0;
        row.wire.input.land(first);
        let error = loop {
            match row.run(&mut host) {
                Ok(said) if said.step() == io::Step::Wait => {}
                Ok(_) => {
                    count += 1;
                    assert!(count <= most + 2, "{count}");
                    row.wire.input.land(next);
                }
                Err(error) => break error,
            }
        };
        assert!(matches!(error, Error::Tls(_)));
    }
}

#[test]
fn units() {
    use crate::peer::sizes;
    use dope_manifold::io::Why;
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let pair = peer::Pair::aes();
    let mut host = pair.host(Some(&line));
    let mut row = crate::Accept::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
    let hello = peer::send(&mut pair.peer(false));
    for part in hello[5..].chunks(10) {
        row.wire.input.land(&[22, 3, 1, 0, part.len() as u8]);
        row.wire.input.land(part);
    }
    row.wire.units = 9;
    let left = sizes(row.wire.input.left()).len();
    assert_eq!(row.step(&mut host), io::Step::Again(Why::Spent));
    assert_eq!(sizes(row.wire.input.left()).len(), left - 10);
}
