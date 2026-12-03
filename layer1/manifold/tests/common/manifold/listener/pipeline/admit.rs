use o3::buffer::storage;
use o3::buffer::write::Sink as _;
use std::{cell::Cell, convert, pin::Pin, rc::Rc};

use dope_core::{
    driver::{self, route},
    driver::Seed,
};
use dope_manifold::{
    app::{receive, receive::Outcome},
    network::listener::{
        conn::{self, write},
        handler::{Application, failures},
    },
};
use dope_manifold::network::conn::egress;
use dope_manifold::network::wire::Identity;
use dope_test::harness::observe::VecCellExt as _;
use dope_test::harness::signals::Gate;
use o3::buffer::{bytes::TryRetain, resident};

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
    Write(Result<(), write::error::Admission>, egress::Pending),
}

pub struct Admit {
    pub(crate) gate: Gate,
    pub(crate) events: Rc<Cell<Vec<Event>>>,
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Admit {
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Egress = Payload<'d>;
    type EgressTag = ();
    type EgressMode = egress::exec::Guaranteed<resident::bound::AtMost<6>>;
    type Input = receive::Borrowed;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn close(
        self: Pin<&mut Self>,
        _: &mut (),
        _: conn::Id<'d, ID>,
    ) {
        self.get_mut().gate.hit();
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Identity, Payload<'d>, (), Self::EgressMode>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where 'w: 'call {
        let event = Event::Chunk(chunk.as_ref().len());
        self.events.push(event);
        for (header, body) in [
            (FIRST_HEADER, Some(storage::Shared::<resident::State<'_>>::from(&FIRST_BODY[..]))),
            (
                SECOND_HEADER,
                Some(storage::Shared::<resident::State<'_>>::from(&SECOND_BODY[..])),
            ),
            (THIRD_HEADER, Some(storage::Shared::<resident::State<'_>>::from(&THIRD_BODY[..]))),
            (FIRST_REPLY.as_slice(), None),
            (SECOND_REPLY.as_slice(), None),
        ] {
            let mut output_slot = std::mem::MaybeUninit::uninit();
            let result = match write::raw::Output::try_new(&mut conn, driver, &mut output_slot) {
                Ok(mut output) => {
                    let (first, rest) = header.split_at(1);
                    output.get_mut().header().write_slice(first).unwrap();
                    output.get_mut().header().write_slice(rest).unwrap();
                    match body {
                        Some(body) => write::raw::Output::try_publish(
                            write::raw::Output::stage(output, body), (), write::End::Open,
                        ).ok().expect("publication"),
                        None => write::raw::Output::finish(output, write::End::Open),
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
