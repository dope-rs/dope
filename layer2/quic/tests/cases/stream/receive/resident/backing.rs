use crate::cases::stream::receive::resident;
use crate::common::suite::owners::Capture;
use crate::common::{recovery, runtime, suite::owners::Pair};
use dope::core::executor::{drive::clock, session};
use dope::runtime::shutdown;
use dope_quic::{
    conn::{
        id,
        stream::{
            Error, SendOutcome, event,
            resident::{Attach, Bind, Bound, Fault, Owner, Release},
        },
    },
    errors::Code,
    stream::{
        release,
        send::{self, admit},
    },
    wire::stream::{Direction, Id},
};
use o3::buffer::{self, resident::State, segments, storage};
use std::convert::Infallible;
use std::ops::ControlFlow;

pub(super) fn released<'case: 'd, 'd>(
    app: &mut session::App<'_, '_, 'd, Pair<'case, 'd>, recovery::Teardown<2>, shutdown::Source>,
    client: id::Handle<id::Driver<'d>, 1>,
    bound: clock::Bound<clock::Span>,
) -> Result<(Id, Id), runtime::Error> {
    let (id, resident) = Pair::until(app, client, bound, |_, mut sender, _, _, _| {
        resident::writable(&mut sender);
        if sender.view().send().charge().wire_bytes != 0 {
            return ControlFlow::Continue(());
        }
        let mut first = Vec::with_capacity(2400);
        first.extend_from_slice(&[0x31; 2400]);
        let first = storage::Shared::try_from(&mut first).expect("first retained owner");
        let mut second = Vec::with_capacity(96);
        second.extend_from_slice(&[0x32; 23]);
        let second = storage::Shared::try_from(&mut second).expect("second retained owner");
        let resident = buffer::Residency::resident(&first) + buffer::Residency::resident(&second);
        let mut source = segments::raw::Data::<'_, (), Infallible>::new(
            storage::Shared::<State<'_>>::from(first),
        );
        let second = segments::raw::Data::new(storage::Shared::<State<'_>>::from(second))
            .expect("nonempty second retained owner");
        assert!(segments::raw::Data::try_extend(&mut source, second).is_ok());
        let parts = (
            send::Buffer::inline(b"inline-prefix").expect("inline prefix"),
            Some(send::Buffer::Retained(
                source.expect("nonempty retained owners"),
            )),
            send::Boundary::End,
        );
        let stream = sender.sender().open_uni().expect("retained stream");
        assert!(matches!(
            sender.sender().try_send(stream, parts),
            SendOutcome::Accepted
        ));
        ControlFlow::Break((stream.id(), resident))
    })?;
    let (inline, owned) = {
        let mut read = 0;
        let mut grants = 0u8;
        let mut held = Vec::new();
        Pair::until(app, client, bound, |mut conn, mut sender, _, capture, _| {
            resident::writable(&mut sender);
            let stream = conn
                .registry()
                .resolve_recv(id)
                .expect("retained receive direction");
            loop {
                let (part, _) = conn.receiver().hold_eof(stream);
                let Some(part) = part else { break };
                assert!(!part.as_ref().is_empty());
                read += part.as_ref().len();
                assert!(read <= b"inline-prefix".len() + 2400 + 23);
                held.push(part.detach(&mut conn));
            }
            let total = b"inline-prefix".len() + 2400 + 23;
            let view = sender.view();
            if grants < 2 {
                let target = (usize::from(grants) + 1) * 1200;
                assert!(read <= target);
                if read == target && view.send().charge().wire_bytes == total - target {
                    let mut receipts = 0;
                    for (source, charge, cause) in capture.0.iter() {
                        if source.id() == id {
                            receipts += 1;
                            assert!(matches!(cause, release::Cause::Acked));
                            assert!(charge.is_empty());
                        }
                    }
                    assert!(receipts != 0, "partial ACK emits release evidence");
                    assert_eq!(view.send().charge().resident_bytes, resident);
                    for part in held.drain(..) {
                        assert!(part.release(&mut conn).is_ok(), "same receive origin");
                    }
                    grants += 1;
                }
            } else if read == total
                && conn.registry().is_recv_eof(stream)
                && view.try_done(id) == Ok(true)
            {
                assert_eq!(view.send().charge().wire_bytes, 0);
                assert_eq!(view.send().charge().resident_bytes, 0);
                let (mut logical, mut physical, mut owners) = (0, 0, 0);
                for (source, charge, cause) in capture.0.iter() {
                    if source.id() == id {
                        assert!(matches!(cause, release::Cause::Acked));
                        logical += charge.logical_bytes;
                        physical += charge.resident_bytes;
                        owners += charge.owners;
                    }
                }
                assert_eq!((logical, physical, owners), (2400 + 23, resident, 2));
                for part in held.drain(..) {
                    assert!(part.release(&mut conn).is_ok(), "same receive origin");
                }
                let foreign = conn.registry().origin();
                let origin = sender.registry().origin();
                assert!(origin != foreign);
                assert!(Owner::try_new(&sender, foreign).is_err());
                let handle = sender
                    .sender()
                    .open_handle(Direction::Bidi)
                    .expect("resident send stream");
                assert!(handle.try_attach(&mut sender) == Ok(Attach::Added));
                assert!(handle.try_attach(&mut sender) == Ok(Attach::Present));
                assert!(handle.try_release(&mut sender) == Ok(Release::Unbound));
                assert!(handle.try_slot(&sender) == Ok(None));
                assert!(handle.try_bind(&mut sender, 17) == Ok(Bind::Added));
                assert!(handle.try_slot(&sender) == Ok(Some(17)));
                assert!(handle.try_bind(&mut sender, 17) == Ok(Bind::Present));
                let fault = Fault::Bound {
                    local: handle.local(),
                    expected: 18,
                    actual: 17,
                };
                assert!(handle.try_bind(&mut sender, 18) == Err(fault));
                assert!(Bound::try_new(&mut sender, handle, 18).err() == Some(fault));
                Bound::try_new(&mut sender, handle, 17)
                    .expect("binding")
                    .unbind();
                assert!(handle.try_slot(&sender) == Ok(None));
                let local = handle.local();
                let owner = Owner::try_new(&sender, origin).expect("same resident origin");
                let handle = owner
                    .bind(&sender, local)
                    .expect("resident remains live after unbind");
                let send = sender
                    .registry()
                    .resolve_send(local.id())
                    .expect("inline send direction");
                assert_eq!(sender.view().try_buffered(local.id()), Ok(0));
                assert_eq!(sender.view().try_open(local.id()), Ok(true));
                let inline = (
                    send::Buffer::inline(b"inline-only").expect("inline payload"),
                    None,
                    send::Boundary::More,
                );
                match sender.sender().try_write(handle, inline) {
                    admit::Outcome::Admitted(admitted) => admitted.commit(),
                    _ => panic!("inline admission"),
                }
                let owned = sender
                    .sender()
                    .open_handle(Direction::Uni)
                    .expect("owned reset stream");
                let bytes = vec![0xa5; 257];
                let capacity = bytes.capacity();
                let parts = (send::Buffer::Owned(bytes), None, send::Boundary::More);
                match sender.sender().try_write(owned, parts) {
                    admit::Outcome::Admitted(admitted) => admitted.commit(),
                    _ => panic!("owned admission"),
                }
                assert_eq!(sender.view().try_buffered(local.id()), Ok(11));
                assert_eq!(sender.view().try_buffered(owned.local().id()), Ok(257));
                let mut releases = Vec::new();
                assert!(
                    sender
                        .sender()
                        .try_reset(handle, Code::from_u8(0x11), &mut Capture(&mut releases))
                        .is_ok()
                );
                assert_eq!(
                    sender.sender().send(send, b"late"),
                    Err(Error::Discarded(admit::Cause::Reset))
                );
                assert_eq!(sender.sender().send(send, &[]), Ok(()));
                sender.sender().finish(send).expect("reset finish is inert");
                sender
                    .sender()
                    .reset(send, Code::from_u8(0x11), &mut ())
                    .expect("repeat reset is inert");
                assert_eq!(sender.view().try_buffered(local.id()), Ok(0));
                assert_eq!(sender.view().try_buffered(owned.local().id()), Ok(257));
                assert_eq!(sender.view().try_open(local.id()), Ok(false));
                assert_eq!(sender.view().try_open(owned.local().id()), Ok(true));
                assert_eq!(releases.len(), 1);
                let (source, charge, cause) = releases[0];
                assert!(source.id() == local.id());
                assert!(matches!(cause, release::Cause::Reset));
                assert!(charge.is_empty());
                for _ in 0..2 {
                    assert!(
                        sender
                            .sender()
                            .try_reset(owned, Code::MAX, &mut Capture(&mut releases))
                            .is_ok()
                    );
                }
                assert_eq!(releases.len(), 2, "repeat RESET releases no second owner");
                let (source, charge, cause) = releases[1];
                assert!(source.id() == owned.local().id());
                assert!(matches!(cause, release::Cause::Reset));
                assert_eq!(
                    (charge.logical_bytes, charge.resident_bytes, charge.owners),
                    (257, capacity, 1),
                );
                assert_eq!(sender.view().try_done(local.id()), Ok(false));
                assert_eq!(sender.view().try_done(owned.local().id()), Ok(false));
                return ControlFlow::Break((local.id(), owned.local().id()));
            }
            ControlFlow::Continue(())
        })?
    };
    let (id, resident) = Pair::until(app, client, bound, |mut conn, mut sender, _, capture, _| {
        if sender.view().try_done(inline) != Ok(true) || sender.view().try_done(owned) != Ok(true) {
            return ControlFlow::Continue(());
        }
        assert!(
            !sender.view().has_events(),
            "RESET retirement posts no stream event"
        );
        for id in [inline, owned] {
            let mut receipts = 0;
            for (source, charge, cause) in capture.0.iter() {
                if source.id() == id {
                    assert!(matches!(cause, release::Cause::ResetAcked));
                    assert!(charge.is_empty());
                    receipts += 1;
                }
            }
            assert_eq!(receipts, 1, "native RESET acknowledgement retires once");
        }
        loop {
            match conn.receiver().poll_event() {
                Some(event::Item::Reset {
                    id,
                    error_code: code,
                }) if id.id() == owned => {
                    assert_eq!(code, Code::MAX);
                    break;
                }
                Some(_) => {}
                None => panic!("maximum RESET code reached the original receiver"),
            }
        }
        while conn.receiver().poll_event().is_some() {}
        let stream = sender.sender().open_uni().expect("owned stream");
        let bytes = vec![0x5a; 257];
        let resident = bytes.capacity();
        assert!(matches!(
            sender.sender().try_send(stream, send::Buffer::Owned(bytes)),
            SendOutcome::Accepted,
        ));
        ControlFlow::Break((stream.id(), resident))
    })?;
    let mut read = 0;
    let duplex = Pair::until(app, client, bound, |mut conn, mut sender, _, capture, _| {
        resident::writable(&mut sender);
        while let Some(event) = conn.receiver().poll_event() {
            match event {
                event::Item::Writable => {}
                event::Item::Readable { id: actual } => {
                    assert_eq!(actual.id(), id);
                    while let (Some(held), _) = conn.receiver().hold_eof(actual) {
                        let bytes = held.as_ref();
                        let end = read + bytes.len();
                        assert_eq!([0x5a; 257].get(read..end), Some(bytes));
                        read = end;
                        held.release(&mut conn);
                    }
                }
                _ => panic!("owned receive event"),
            }
        }
        if read != 257 || sender.view().send().charge().wire_bytes != 0 {
            return ControlFlow::Continue(());
        }
        let mut returned = 0;
        for (source, charge, cause) in capture.0.iter() {
            if source.id() == id {
                assert!(matches!(cause, release::Cause::Acked));
                if !charge.is_empty() {
                    assert_eq!(
                        (charge.logical_bytes, charge.resident_bytes, charge.owners),
                        (257, resident, 1),
                    );
                    returned += 1;
                }
            }
        }
        assert_eq!(returned, 1, "Owned backing is returned exactly once");
        let request = sender.sender().open_bidi().expect("client Bidi");
        sender
            .sender()
            .send(request.send(), b"request")
            .expect("request bytes");
        sender.sender().finish(request.send()).expect("request FIN");
        assert_eq!(
            sender.sender().send(request.send(), b"late"),
            Err(Error::Discarded(admit::Cause::Finished)),
        );
        assert_eq!(sender.sender().send(request.send(), &[]), Ok(()));
        sender
            .sender()
            .finish(request.send())
            .expect("repeat FIN is inert");
        let reverse = conn.sender().open_bidi().expect("server Bidi");
        assert!(matches!(
            conn.sender().try_send(
                reverse.send(),
                send::Buffer::inline(b"frame-").expect("inline prefix")
            ),
            SendOutcome::Accepted,
        ));
        let body =
            segments::raw::Data::<'_, (), Infallible>::new(storage::Shared::<State<'_>>::from(
                storage::Shared::try_copy(b"body").expect("retained body"),
            ))
            .expect("nonempty retained body");
        assert!(matches!(
            conn.sender()
                .try_send(reverse.send(), send::Buffer::Retained(body)),
            SendOutcome::Accepted,
        ));
        conn.sender().finish(reverse.send()).expect("reverse FIN");
        ControlFlow::Break((request.id(), reverse.id()))
    })?;
    Ok(duplex)
}
