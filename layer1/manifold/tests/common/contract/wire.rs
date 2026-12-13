use {
    crate::common::Buffer,
    dope_core::driver::{self, Seed, route::Identity},
    dope_core::io::transfer,
    dope_manifold::{
        app::receive::{Borrowed, Delivery, Outcome},
        network::{
            conn::{
                Stated,
                egress::{NonEmpty, exec::Fallible},
            },
            listener::{
                conn,
                handler::{self, events, failures},
            },
            wire::{
                self, failure, open,
                receive::{Transparent, mode::Disabled},
                send::{self, progress},
                terminal,
            },
        },
    },
    dope_test::{
        alloc::Tracker,
        harness::signals::{LocalGateRef, Progress as _},
    },
    o3::{
        buffer::bytes::TryRetain,
        mem::{self, slot},
    },
    std::{convert::Infallible, io, pin::Pin, ptr, task::Poll},
};

pub struct Output<'a, 'body, const COPY: bool, const REJECT: bool> {
    pub inputs: &'a [NonEmpty<&'body [u8]>],
    pub returned: LocalGateRef<'a>,
    pub retired: LocalGateRef<'a>,
    pub failed: LocalGateRef<'a>,
}

pub struct Wire<const COPY: bool, const REJECT: bool>;

impl<const COPY: bool, const REJECT: bool> failure::Errors<failure::Terminal>
    for Wire<COPY, REJECT>
{
    type Error<'d> = u8;
}

impl<'w, 'd: 'w, ID: Identity + 'w, const COPY: bool, const REJECT: bool>
    open::Runtime<'w, 'd, Wire<COPY, REJECT>, ID> for ()
{
    fn try_open(&mut self) -> Result<Option<((), Buffer<8>)>, open::Error<'w, Wire<COPY, REJECT>>> {
        Ok(Some(((), Buffer::default())))
    }
}

impl<const COPY: bool, const REJECT: bool> wire::Spec for Wire<COPY, REJECT> {
    type Connection<'d, ID: Identity + 'd> = ();
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = ();
    type Runtime<'w, 'd: 'w, ID: Identity + 'w> = ();
    type SendStorage<'d> = Buffer<8>;
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Possible;
    type Bootstrap = ();
    type Receive = Transparent<Disabled>;

    fn encode<'input, 'w, ID: Identity + 'w, I: send::Source<'input>>(
        _: &mut (),
        store: &mut Buffer<8>,
        input: &mut progress::Input<'input, I>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        let measured = Tracker::begin();
        let result = if REJECT {
            store.bytes = (*b"retained").into();
            Err(terminal::Error::from_cause(7))
        } else {
            if COPY {
                store.prepare(input);
            } else {
                assert!(input.write_to(transfer::Len::MAX, &mut io::sink()).is_ok());
            }
            Ok(())
        };
        assert_eq!(measured.finish(), Default::default());
        Poll::Ready(result)
    }
}

impl<'body: 'd, 'w, 'd: 'w, ID: Identity, const COPY: bool, const REJECT: bool>
    handler::Application<'w, 'd, ID> for Output<'_, 'body, COPY, REJECT>
{
    type Conn = ();
    type Build = Infallible;
    type Wire = Wire<COPY, REJECT>;
    type Native = crate::common::Fixed;
    type WireFailure = Self;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = &'body [u8];
    type EgressTag = usize;
    type EgressMode = Fallible;
    type Input = Delivery<Borrowed, false, false>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<(), Infallible> {
        Ok(())
    }

    fn receive<'call, I: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        input: I,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        assert_eq!(input.as_ref(), b"x");
        for (index, &body) in self.inputs.iter().enumerate() {
            let mut place = mem::raw::Storage::new(());
            let value = place.insert((body, index));
            assert!(conn.try_send(value, driver).is_ok());
        }
        if COPY && !REJECT {
            conn.close_after(Stated::Handler);
        }
        Outcome::Continue
    }

    fn released(
        self: Pin<&mut Self>,
        _: conn::Id<'d, ID>,
        owner: slot::Occupied<'_, Self::Egress>,
        index: usize,
        cause: handler::Disposition,
    ) {
        assert_eq!(index, self.returned.hits() as usize);
        assert!(ptr::eq(*owner, *self.inputs[index].as_inner()));
        match cause {
            handler::Disposition::Closed => assert!(REJECT),
            handler::Disposition::Sent => assert!(!REJECT),
        }
        self.returned.hit();
    }
}

impl<'body: 'd, 'w, 'd: 'w, ID: Identity, const COPY: bool, const REJECT: bool>
    events::Closing<'w, 'd, ID, Self> for Output<'_, 'body, COPY, REJECT>
{
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        if let events::End::Retired(_) = end {
            assert_eq!(self.returned.hits() as usize, self.inputs.len());
            self.retired.hit();
        }
    }
}

impl<'body: 'd, 'w, 'd: 'w, ID: Identity, const COPY: bool, const REJECT: bool>
    failures::Policy<'w, 'd, Self, ID> for Output<'_, 'body, COPY, REJECT>
{
    fn open_failed(_: Pin<&mut Self>, cause: failures::Open<'w, Wire<COPY, REJECT>>) {
        if let failures::Open::Wire(cause) = cause {
            cause.eliminate()
        }
    }

    fn wire_failed(
        app: Pin<&mut Self>,
        _: &mut (),
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
        cause: terminal::Error<'w, Wire<COPY, REJECT>>,
    ) {
        assert_eq!(cause.into_parts(), (7, None));
        app.failed.hit();
    }
}
