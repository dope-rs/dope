use crate::common::manifold::listener::observe_end;
use std::mem::MaybeUninit;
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
    dope_test::harness::signals::Gate,
    o3::buffer::{
        bytes::TryRetain,
        resident::{self, bound},
        storage,
        write::Sink as _,
    },
    std::{convert, pin::Pin},
};

type Payload<'d> = storage::Shared<resident::State<'d>>;

pub const FIRST_REPLY: [u8; 8000] = [0xA1; 8000];
pub const SECOND_REPLY: [u8; 9000] = [0xB2; 9000];

pub struct Admit<'a>(pub(crate) &'a Gate);

impl Admit<'_> {
    fn try_write<'w, 'd: 'w, ID: route::Identity>(
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), error::Admission> {
        let writes: [(&[u8], Option<&[u8]>); 5] = [
            (b"first:", Some(b"body;")),
            (b"second:", Some(b"owner;")),
            (b"third:", Some(b"lease;")),
            (&FIRST_REPLY, None),
            (&SECOND_REPLY, None),
        ];
        for (index, (header, body)) in writes.into_iter().enumerate() {
            let mut backing = MaybeUninit::uninit();
            let mut output = write::Turn::try_admit::<false>(&mut conn, driver, &mut backing)?;
            let (first, rest) = header.split_at(1);
            assert!(output.get_mut().header().write_slice(first).is_ok());
            assert!(output.get_mut().header().write_slice(rest).is_ok());
            if let Some(body) = body {
                let staged = write::Turn::stage(output, Payload::from(body));
                assert!(write::Staged::try_publish(staged, (), write::End::Open).is_ok());
            } else {
                drop(write::Turn::finish(output, write::End::Open));
            }
            if index == 0 {
                assert!(matches!(conn.pending(), egress::Pending::Present));
            }
        }
        Ok(())
    }
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Admit<'_> {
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
    type Input = receive::Delivery<receive::Borrowed, false, false>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        assert!(!chunk.as_ref().is_empty());
        let result = Self::try_write(conn, driver);
        assert!(result.is_ok(), "{result:?}");
        Outcome::CloseAfter
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Admit<'_> {
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        observe_end(end, self.0, None);
    }
}
