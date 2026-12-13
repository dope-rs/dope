pub mod common;
use dope_test::turn::Reach as _;

use std::rc::Rc;

use dope_manifold::network::conn::egress;
use dope_manifold::{
    app::{env::Bundle, receive},
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::harness::peer::{self, Peer};
use o3::buffer::storage;

use crate::common::{
    manifold::listener::terminal::{
        Ingress, OWNED_REPLY, Probe,
        wire::{self, Event, Mode, Wire},
    },
    scenario::case::Listener,
};

#[test]
fn resumes_owned_plaintext() {
    let wire = wire::Probe::new(Mode::CleanOnEof { control: false });
    let setup =
        Listener::<receive::Delivery<receive::Borrowed, false, true>>::new::<1>(Default::default())
            .direct(0);
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
            Probe {
                wire: &wire,
                ingress: Ingress::Owned(Some(
                    egress::NonEmpty::try_new(
                        storage::Shared::try_copy(OWNED_REPLY).expect("owned reply"),
                    )
                    .expect("nonempty owned reply"),
                )),
            },
            Rc::clone(&wire),
            |case| {
                Peer::at(case.inspect().local_addr())
                    .with(
                        |stream| -> Result<_, peer::Error> {
                            stream.write_all(b"x")?;
                            let mut response = [0; OWNED_REPLY.len()];
                            stream.read_exact(&mut response)?;
                            Ok(response)
                        },
                        |peer| {
                            case.reach(&wire.close, 1);
                            case.reach(&wire.retired, 1);
                            assert_eq!(
                                &peer.finish().expect("peer finish").expect("peer I/O"),
                                OWNED_REPLY
                            );
                        },
                    )
                    .expect("peer");
            },
        )
        .expect("listener lifecycle");
    assert_eq!(
        wire.events.take(),
        [
            Event::Chunk(b"x".to_vec()),
            Event::Owned(Some(OWNED_REPLY.len())),
            Event::Eof,
            Event::Close,
            Event::Retired,
        ]
    );
}

#[test]
fn retires_plaintext() {
    let wire = wire::Probe::new(Mode::CleanOnData);
    let setup =
        Listener::<receive::Delivery<receive::Borrowed, false, true>>::new::<1>(Default::default());
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
            Probe {
                wire: &wire,
                ingress: Ingress::Reply,
            },
            Rc::clone(&wire),
            |case| {
                Peer::at(case.inspect().local_addr())
                    .exchange(b"terminal".to_vec(), |peer| {
                        case.reach(&wire.close, 1);
                        case.reach(&wire.retired, 1);
                        assert!(
                            peer.finish()
                                .expect("peer finish")
                                .expect("peer I/O")
                                .is_empty()
                        );
                    })
                    .expect("peer");
            },
        )
        .expect("listener lifecycle");
    assert_eq!(
        wire.events.take(),
        [
            Event::Chunk(b"terminal".to_vec()),
            Event::Eof,
            Event::Close,
            Event::Retired
        ]
    );
}
