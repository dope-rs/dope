use std::net::IpAddr;
use {
    crate::common::Buffer,
    dope_core::{
        driver::{self, Seed, route::Identity},
        io::transfer,
    },
    dope_manifold::{
        app::receive::{Borrowed, Outcome},
        network::{
            conn::egress::{NonEmpty, exec::Fallible},
            listener::{
                conn,
                handler::{self, events, failures},
            },
            wire::{
                self, failure, open,
                receive::{Transparent, mode::Disabled},
                send::{self, progress, reclaim},
                terminal,
            },
        },
    },
    dope_test::{
        alloc::Tracker,
        harness::signals::{Gate, Progress as _},
    },
    o3::{buffer::bytes::TryRetain, mem::slot},
    std::{
        array::IntoIter, cell::Cell, convert::Infallible, iter::Enumerate, mem::MaybeUninit,
        pin::Pin, rc::Rc, task::Poll,
    },
};

pub struct Output<'body, const N: usize, const COPY: bool, const REJECT: bool> {
    pub inputs: Enumerate<IntoIter<NonEmpty<&'body [u8]>, N>>,
    pub expected: [&'body [u8]; N],
    pub returned: Gate,
    pub retired: Gate,
    pub cause: Rc<Cell<Option<u8>>>,
}

impl<const N: usize, const COPY: bool, const REJECT: bool> failure::Errors<failure::Terminal>
    for Output<'_, N, COPY, REJECT>
{
    type Error<'d>
        = u8
    where
        Self: 'd;
}

impl<'body: 'w, 'w, 'd: 'w, ID: Identity + 'w, const N: usize, const COPY: bool, const REJECT: bool>
    open::Runtime<'w, 'd, Output<'body, N, COPY, REJECT>, ID> for ()
{
    fn try_open(
        &mut self,
    ) -> Result<Option<((), Buffer<8>)>, open::Error<'w, Output<'body, N, COPY, REJECT>>> {
        Ok(Some(((), Buffer::default())))
    }
}

impl<const N: usize, const COPY: bool, const REJECT: bool> wire::Spec
    for Output<'_, N, COPY, REJECT>
{
    type Connection<'d, ID: Identity + 'd>
        = ()
    where
        Self: 'd;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd>
        = ()
    where
        Self: 'd;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = ()
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d>
        = Buffer<8>
    where
        Self: 'd;
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Possible;
    type Bootstrap = ();
    type Receive = Transparent<Disabled>;
    type Reclaim = reclaim::OnSubmit;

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
                for _ in input.take(usize::MAX) {}
            }
            Ok(())
        };
        let activity = measured.finish();
        assert_eq!((activity.allocations, activity.deallocations), (0, 0));
        Poll::Ready(result)
    }

    fn after_send<'w, ID: Identity + 'w>(
        _: &mut (),
        store: &mut Buffer<8>,
        sent: transfer::Len,
    ) -> (Result<(), terminal::Error<'w, Self>>, send::Availability)
    where
        Self: 'w,
    {
        send::Consume::consume_max(store, sent);
        (Ok(()), send::Availability::Unchanged)
    }

    fn settle_send<'w, ID: Identity + 'w>(
        _: &mut (),
        store: &mut Buffer<8>,
        sent: transfer::Len,
        _: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> (Poll<()>, send::Availability)
    where
        Self: 'w,
    {
        send::Consume::consume_max(store, sent);
        (Poll::Ready(()), send::Availability::Unchanged)
    }
}

impl<'body: 'd, 'w, 'd: 'w, ID: Identity, const N: usize, const COPY: bool, const REJECT: bool>
    handler::Application<'w, 'd, ID> for Output<'body, N, COPY, REJECT>
{
    type Conn = ();
    type Build = Infallible;
    type Wire = Self;
    type WireFailure = Self;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = &'body [u8];
    type EgressTag = usize;
    type EgressMode = Fallible;
    type Input = Borrowed;

    fn connection(self: Pin<&Self>, _: &Seed, _: Option<&IpAddr>) -> Result<(), Infallible> {
        Ok(())
    }

    fn receive<'call, I: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Self, &'body [u8], usize, Fallible>,
        input: I,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        assert_eq!(input.as_ref(), b"x");
        for (index, body) in self.get_mut().inputs.by_ref() {
            let mut place = MaybeUninit::uninit();
            let value = slot::raw::Vacant::new(&mut place).insert((body, index));
            assert!(conn.try_send(value, driver).is_ok());
        }
        if COPY && !REJECT {
            conn.close_after();
        }
        Outcome::Continue
    }

    fn released(
        self: Pin<&mut Self>,
        _: conn::Id<'d, ID>,
        owner: slot::Occupied<'_, &'body [u8]>,
        index: usize,
        cause: handler::Disposition,
    ) {
        assert_eq!(index, self.returned.hits() as usize);
        let expected = self.expected[index];
        let bytes = *owner;
        assert_eq!(
            (bytes.as_ptr(), bytes.len()),
            (expected.as_ptr(), expected.len())
        );
        assert!(
            cause
                == if REJECT {
                    handler::Disposition::Closed
                } else {
                    handler::Disposition::Sent
                }
        );
        self.returned.hit();
    }

}

impl<'body: 'd, 'w, 'd: 'w, ID: Identity, const N: usize, const COPY: bool, const REJECT: bool>
    events::Closing<'w, 'd, ID, Self> for Output<'body, N, COPY, REJECT>
{
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        if let events::End::Retired(_) = end {
            assert_eq!(self.returned.hits() as usize, N);
            self.retired.hit();
        }
    }
}

impl<'body: 'd, 'w, 'd: 'w, ID: Identity, const N: usize, const COPY: bool, const REJECT: bool>
    failures::Policy<'w, 'd, Output<'body, N, COPY, REJECT>, ID>
    for Output<'body, N, COPY, REJECT>
{
    fn open_failed(_: Pin<&mut Self>, cause: failures::Open<'w, Self>) {
        if let failures::Open::Wire(cause) = cause {
            cause.eliminate()
        }
    }

    fn wire_failed(
        app: Pin<&mut Self>,
        _: &mut (),
        _: conn::Ctx<'_, 'w, 'd, ID, Self, &'body [u8], usize, Fallible>,
        cause: terminal::Error<'w, Self>,
    ) {
        assert_eq!(cause.into_parts(), (7, None));
        assert!(REJECT);
        assert_eq!(app.cause.replace(Some(7)), None);
    }
}
