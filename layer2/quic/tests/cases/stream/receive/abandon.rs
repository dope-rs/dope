use crate::common::{
    peer::{Config, Connections},
    suite::owners::Capture,
};
use dope_quic::conn::Packets;
use dope_quic::conn::life::options::{self, Options};
use dope_quic::{
    conn::{
        self,
        stream::{Error, abandon, event},
    },
    errors::{Code, detail::Access},
    stream::{release, send},
    wire::{packet::cid, stream::Id},
};
use std::time::{Duration, Instant};

#[test]
fn abandons_late_data() {
    let config = Config::default();
    let Connections(mut server, mut client, mut work) = Connections::try_new(
        config.try_build().expect("server options"),
        config.try_build().expect("client options"),
        cid::Id::try_from([0x71; 8]).expect("connection identity"),
    )
    .expect("connected peers");
    let id = client.access(|mut streams| {
        streams.sender().open_bidi().expect("implicit stream");
        streams.sender().open_bidi().expect("future stream").id()
    });
    let code = Code::from_u8(0x95);
    let mut released = Vec::new();
    server.access(|mut streams| {
        let local = streams
            .registry().resolve_send(Id::new(1).expect("local ID"))
            .expect("send direction");
        assert!(matches!(
            streams.sender().abandon_with(local, code, &mut Capture(&mut released)),
            Err(abandon::Error::Access(Access::StreamState)),
        ));
        let beyond = streams
            .registry().resolve_send(Id::new(32).expect("beyond ID"))
            .expect("send direction");
        assert!(matches!(
            streams.sender().abandon_with(beyond, code, &mut Capture(&mut released)),
            Err(abandon::Error::Access(Access::StreamLimit)),
        ));
        let send = streams.registry().resolve_send(id).expect("peer send direction");
        streams
            .sender().abandon_with(send, code, &mut Capture(&mut released))
            .expect("future peer abandonment");
        assert_eq!(streams.view().try_stopped(id), Ok(Some(code)));
        assert_eq!(streams.view().try_open(id), Ok(false));
        assert!(
            matches!(streams.receiver().poll_event(), Some(event::Item::Stopped { id: stopped, error_code })
            if stopped.id() == id && error_code == code)
        );
    });
    client.access(|mut streams| {
        let send = streams
            .registry()
            .resolve_send(id)
            .expect("opened client stream");
        streams
            .sender()
            .send(send, b"late")
            .expect("inflight request");
        streams.sender().finish(send).expect("request FIN");
    });
    let now = Instant::now() + Duration::from_secs(1);
    let (packets, result) = Packets::new(&mut client).send(now);
    result.expect("late request output");
    for mut packet in packets {
        Packets::new(&mut server)
            .recv(&mut work, packet.as_mut(), now)
            .expect("late request arrival");
    }
    server.access(|mut streams| {
        let stream = streams
            .registry()
            .resolve_bidi(id)
            .expect("same peer stream");
        assert_eq!(
            streams.receiver().recv(stream.receive(), ()),
            Some(b"late".to_vec())
        );
        assert!(streams.registry().is_recv_eof(stream.receive()));
        assert_eq!(streams.view().try_open(stream.id()), Ok(false));
        while streams.receiver().poll_event().is_some() {}
    });
    let at = now + Duration::from_millis(1);
    let (packets, result) = Packets::new(&mut server).send(at);
    result.expect("reset output");
    for mut packet in packets {
        Packets::new(&mut client)
            .recv(&mut work, packet.as_mut(), at)
            .expect("reset delivery");
    }
    client.access(|mut streams| {
        assert!(
            matches!(streams.receiver().poll_event(), Some(event::Item::Reset { id: reset, error_code })
            if reset.id() == id && error_code == code)
        );
    });
    let at = now + Duration::from_millis(40);
    for _ in 0..2 {
        let (packets, result) = Packets::new(&mut client).send(at);
        result.expect("reset acknowledgement output");
        for mut packet in packets {
            Packets::new(&mut server)
                .recv(&mut work, packet.as_mut(), at)
                .expect("reset acknowledgement input");
        }
        let (packets, result) = Packets::new(&mut server).send(at);
        result.expect("server acknowledgement output");
        for mut packet in packets {
            Packets::new(&mut client)
                .recv(&mut work, packet.as_mut(), at)
                .expect("server acknowledgement input");
        }
    }
    let releases = released.len();
    server.access(|mut streams| {
        while streams.receiver().poll_event().is_some() {}
        let send = streams
            .registry()
            .resolve_send(id)
            .expect("closed peer identity");
        assert_eq!(streams.view().try_stopped(id), Ok(None));
        assert!(streams.registry().handle(id).is_none());
        streams
            .sender()
            .abandon_with(send, code, &mut Capture(&mut released))
            .expect("closed abandonment is inert");
        assert_eq!(streams.view().try_open(id), Ok(false));
        assert!(streams.receiver().poll_event().is_none());
    });
    assert_eq!(released.len(), releases);
}

#[test]
fn preserves_held_frontier() {
    let mut server: options::Config = Config::default()
        .try_build()
        .expect("server options")
        .into();
    server.streams.events = 1;
    let server = Options::try_from(server).expect("one event slot");
    let Connections(mut server, _client, _work) = Connections::try_new(
        server,
        Config::default().try_build().expect("client options"),
        cid::Id::try_from([0x71; 8]).expect("connection identity"),
    )
    .expect("connected peers");
    let mut released = Vec::new();
    server.access(|mut streams| {
        while streams.receiver().poll_event().is_some() {}
        let first = streams.registry().resolve_send(Id::ZERO).expect("first peer stream");
        streams.sender().abandon_with(first, Code::ZERO, &mut Capture(&mut released))
            .expect("occupy event slot");
        let future = streams.registry().resolve_send(Id::new(4).expect("future ID")).expect("future peer stream");
        let local = streams.sender().open_uni().expect("local stream");
        assert!(matches!(streams.sender().try_send(local, send::Buffer::Owned(vec![1; 4])),
            conn::stream::SendOutcome::Accepted));
        streams.sender().abandon_with(first, Code::ZERO, &mut Capture(&mut released))
            .expect("repeat needs no event slot");
        let before = released.len();
        for stream in [future, local] {
            assert!(matches!(
                streams.sender().abandon_with(stream, Code::ZERO, &mut Capture(&mut released)),
                Err(abandon::Error::Events(shortage)) if shortage.requested.get() == 1 && shortage.available == 0,
            ));
        }
        assert!(streams.registry().handle(future.id()).is_none());
        assert_eq!(streams.sender().send(future, &[]), Err(Error::InvalidStream));
        assert_eq!(streams.view().try_buffered(local.id()), Ok(4));
        assert_eq!(streams.view().try_open(local.id()), Ok(true));
        assert_eq!(released.len(), before);
        assert!(matches!(streams.receiver().poll_event(), Some(event::Item::Stopped { id, .. }) if id == first));
        for stream in [future, local] {
            streams.sender().abandon_with(stream, Code::ZERO, &mut Capture(&mut released))
                .expect("retry after event release");
            assert_eq!(streams.view().try_open(stream.id()), Ok(false));
            assert!(matches!(streams.receiver().poll_event(), Some(event::Item::Stopped { id, .. }) if id == stream));
        }
        assert_eq!(streams.view().try_buffered(local.id()), Ok(0));
        assert!(released.iter().any(|(source, charge, cause)| source.id() == local.id()
            && *cause == release::Cause::Stopped && charge.logical_bytes == 4
            && charge.owners == 1));
    });
}
