use std::mem::MaybeUninit;
use std::net::IpAddr;
use {
    dope_core::driver::{self, Seed, route},
    dope_manifold::{
        app::receive::{self, Outcome},
        network::{
            conn::egress::{self, exec},
            listener::{
                conn::write::{self, error},
                handler::{Application, events, failures},
            },
            wire::Identity,
        },
    },
    dope_test::harness::{observe::VecCellExt as _, signals::Gate},
    o3::buffer::{
        bytes::TryRetain,
        resident::{self, bound},
        storage,
        write::Sink as _,
    },
    std::{cell::Cell, convert, pin::Pin, rc::Rc},
};

type Payload<'d> = storage::Shared<resident::State<'d>>;

pub const FIRST_HEADER: &[u8] = b"first:";
pub const FIRST_BODY: &[u8; 5] = b"body;";
pub const SECOND_HEADER: &[u8] = b"second:";
pub const SECOND_BODY: &[u8; 6] = b"owner;";
pub const THIRD_HEADER: &[u8] = b"third:";
pub const THIRD_BODY: &[u8; 6] = b"lease;";

pub const FIRST_REPLY: [u8; 8000] = [0xA1; 8000];
pub const SECOND_REPLY: [u8; 9000] = [0xB2; 9000];

pub enum Event {
    Chunk(usize),
    Write(Result<(), error::Admission>, egress::Pending),
}

pub struct Admit {
    pub(crate) gate: Gate,
    pub(crate) events: Rc<Cell<Vec<Event>>>,
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Admit {
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = Identity;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = Payload<'d>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::AtMost<6>>;
    type Input = receive::Borrowed;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
        _: &(),
    ) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let event = Event::Chunk(chunk.as_ref().len());
        self.events.push(event);
        for (header, body) in [
            (
                FIRST_HEADER,
                Some(storage::Shared::<resident::State<'_>>::from(
                    &FIRST_BODY[..],
                )),
            ),
            (
                SECOND_HEADER,
                Some(storage::Shared::<resident::State<'_>>::from(
                    &SECOND_BODY[..],
                )),
            ),
            (
                THIRD_HEADER,
                Some(storage::Shared::<resident::State<'_>>::from(
                    &THIRD_BODY[..],
                )),
            ),
            (FIRST_REPLY.as_slice(), None),
            (SECOND_REPLY.as_slice(), None),
        ] {
            let mut backing = MaybeUninit::uninit();
            let result = match write::raw::Turn::try_admit::<false>(&mut conn, driver, &mut backing)
            {
                Ok(mut output) => {
                    let (first, rest) = header.split_at(1);
                    assert!(output.get_mut().header().write_slice(first).is_ok());
                    assert!(output.get_mut().header().write_slice(rest).is_ok());
                    match body {
                        Some(body) => {
                            assert!(
                                write::raw::Staged::try_publish(
                                    write::raw::Turn::stage(output, body),
                                    (),
                                    write::End::Open
                                )
                                .is_ok()
                            )
                        }
                        None => drop(write::raw::Turn::finish(output, write::End::Open)),
                    }
                    Ok(())
                }
                Err(cause) => Err(cause),
            };
            let event = Event::Write(result, conn.pending());
            self.events.push(event);
        }
        Outcome::CloseAfter
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Admit {
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        if let events::End::Closing(_) = end {
            self.get_mut().gate.hit();
        }
    }
}
