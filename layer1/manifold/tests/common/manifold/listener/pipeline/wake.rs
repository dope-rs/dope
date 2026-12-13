use crate::common::manifold::listener::{Header, observe_end};
use {
    crate::common::manifold::listener::coupled::QUEUED_BODY,
    dope_core::{
        driver::{self, Seed, route},
        io::transfer,
    },
    dope_manifold::{
        app::receive::{self, Outcome},
        network::{
            conn::{
                Stated,
                egress::{self, exec},
            },
            listener::{
                conn::{
                    self,
                    write::{self, body, error},
                },
                handler::{Application, events, failures},
            },
            wire::Identity,
        },
    },
    dope_net::link::egress::{WireError, load},
    dope_test::{alloc::Tracker, harness::signals::Gate},
    o3::{
        buffer::{
            bytes::TryRetain,
            resident::{self, bound},
            segments::{self, scatter},
            storage,
            write::Sink as _,
        },
        mem,
    },
    std::{convert, mem::MaybeUninit, pin::Pin},
};

pub struct Wake<'a> {
    pub(crate) gate: &'a Gate,
    pub(crate) deferred: bool,
    pub(crate) woken: bool,
}

impl Wake<'_> {
    fn drain<'d, ID: route::Identity>(
        &mut self,
        state: &mut u8,
        conn: &mut conn::Ctx<
            '_,
            '_,
            'd,
            conn::Bundle<'d, ID, Identity, storage::Shared<resident::State<'d>>>,
        >,
        driver: &mut driver::Local<'d>,
    ) {
        while *state < 3 {
            if self.deferred {
                assert_eq!(*state, 2);
                let mut place = mem::raw::Storage::new(());
                let value = place.insert((egress::NonEmpty::from_array(b"C"), ()));
                if let Err(rejected) = conn.try_send(value, driver) {
                    assert!(matches!(rejected.into_parts().1, body::Error::Deferred(_)));
                    return;
                }
                conn.close_after(Stated::Handler);
            } else {
                let mut backing = MaybeUninit::uninit();
                let mut output = match Header::try_admit::<false>(conn, driver, &mut backing) {
                    Ok(output) => output,
                    Err(cause) => {
                        assert!(matches!(cause, error::Admission::Deferred(_)));
                        self.deferred = true;
                        return;
                    }
                };
                assert!(output.get_mut().header().write_byte(b'A' + *state).is_ok());
                drop(write::Turn::finish(output, write::End::Open));
            }
            *state += 1;
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Wake<'_> {
    type Conn = u8;
    type Build = convert::Infallible;
    type Wire = Identity;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = exec::Fallible;
    type Input = receive::Delivery<receive::Borrowed, false, false>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(0)
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut u8,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        assert!(!chunk.as_ref().is_empty());
        self.get_mut().drain(state, &mut conn, driver);
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Activity<'w, 'd, ID, Self> for Wake<'_> {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut u8,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Activate = reason {
            let this = self.get_mut();
            this.woken = true;
            this.drain(state, &mut conn, driver);
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Wake<'_> {
    fn closing(self: Pin<&mut Self>, state: &mut u8, end: events::End<'_, 'd, ID>) {
        assert!(self.deferred && self.woken);
        assert_eq!(*state, 3);
        observe_end(end, self.gate, None);
    }
}

pub struct Zero<'a>(pub(crate) &'a Gate);

impl Zero<'_> {
    fn try_output<'w, 'd: 'w, ID: route::Identity>(
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), error::Admission> {
        let work = conn.work();
        let before = work.remaining();
        assert_ne!(before, 0);
        let mut backing = MaybeUninit::uninit();
        let turn = write::Turn::<_>::try_admit::<true>(&mut conn, driver, &mut backing)?;
        drop(write::Turn::finish(turn, write::End::Open));
        assert_eq!(work.remaining(), before);

        for extra in [0, 1] {
            let mut source: Option<segments::raw::Data<'_>> = None;
            let mut left = transfer::MAX_BYTES + extra;
            while left != 0 {
                let len = left.min(QUEUED_BODY.len());
                let bytes = storage::Shared::<resident::State<'_>>::from(&QUEUED_BODY[..len]);
                if let Some(segment) = segments::raw::Data::new(bytes) {
                    assert!(segments::raw::Data::try_extend(&mut source, segment).is_ok());
                }
                left -= len;
            }
            let mut backing = MaybeUninit::uninit();
            let mut output = write::Turn::try_admit::<false>(&mut conn, driver, &mut backing)?;
            assert!(output.get_mut().header().write_byte(b'X').is_ok());
            let result = source.map(|payload| {
                let staged = write::Turn::stage(output, payload);
                write::Staged::try_publish(staged, (), write::End::Open)
            });
            assert!(matches!((extra, result),
                (0, Some(Err(egress::Failure::Mismatch(egress::Cause::Wire(WireError::Total(cause))))))
                | (1, Some(Err(egress::Failure::Mismatch(egress::Cause::Payload(load::Error::Transfer(cause))))))
                    if cause.actual() == transfer::MAX_BYTES + 1
            ));
            assert_eq!(work.remaining(), before);
            assert!(matches!(conn.pending(), egress::Pending::Absent));
        }

        let measure = Tracker::begin();
        let mut backing = MaybeUninit::uninit();
        let mut output = Header::try_admit::<false>(&mut conn, driver, &mut backing)?;
        let mut header = output.get_mut().header();
        assert_eq!(header.remaining(), write::HEADER_CAPACITY);
        assert!(header.write_byte(b'X').is_ok());
        write::Turn::discard(output, write::End::Open);
        assert_eq!(work.remaining(), before);
        assert!(matches!(conn.pending(), egress::Pending::Absent));

        let mut backing = MaybeUninit::uninit();
        let mut output = Header::try_admit::<false>(&mut conn, driver, &mut backing)?;
        assert!(output.get_mut().header().write_byte(b'Z').is_ok());
        drop(write::Turn::finish(output, write::End::Close));
        let activity = measure.finish();
        assert_eq!((activity.allocations, activity.allocated_bytes), (0, 0));
        assert_eq!(work.remaining() + 1, before);
        Ok(())
    }
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Zero<'_> {
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = Identity;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = scatter::raw::Retained<'d>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::AtMost<0>>;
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
        let result = Self::try_output(conn, driver);
        assert!(result.is_ok(), "{result:?}");
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Zero<'_> {
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        observe_end(end, self.0, None);
    }
}
