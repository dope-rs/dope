use std::{cell::Cell, rc::Rc};

use dope_core::{driver::route::Identity, io::recv};
use dope_manifold::network::connection::pool::recv::input;
use dope_manifold::network::wire;
use dope_manifold::network::wire::{failure, open, receive, send, terminal};
use dope_manifold::network::wire::receive::{batch, eof, mode, reserve};
use o3::{base::marker::ThreadBound, buffer::storage::inline};

#[derive(Default)]
pub struct Buffer<const CAP: usize>(pub inline::Bytes<CAP, u16>, pub ThreadBound);

impl<const CAP: usize> send::Store for Buffer<CAP> {
    fn as_slice(&self) -> &[u8] {
        self.0.as_ref()
    }

    fn release(_: o3::mem::slot::Occupied<'_, Self>) -> send::Availability {
        send::Availability::Unchanged
    }
}

/// The first byte models authenticated final plaintext from a transforming wire.
pub struct Eof {
    input: Rc<Cell<Input>>,
    thread: ThreadBound,
}

pub struct Receipt;

impl input::Mode<Eof> for Receipt {
    type Kind = input::Retained;
    type Ingress = <Eof as input::Execution>::Retained;
    type Receipt = bool;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Input {
    Empty,
    Final,
    Unexpected,
}

impl Eof {
    pub fn new(input: Rc<Cell<Input>>) -> Self {
        Self {
            input,
            thread: ThreadBound::NEW,
        }
    }

    fn observe(&self, bytes: &[u8]) {
        if self.input.get() != Input::Unexpected {
            self.input.set(if bytes == b"F" {
                Input::Final
            } else {
                Input::Unexpected
            });
        }
    }
}

impl wire::Spec for Eof {
    type Connection<'d, ID: Identity + 'd> = Self;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = Self;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Self
    where
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Possible;
    type Bootstrap = Self;
    type Receive = Self;
    type Send = send::Direct;
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Eof, ID> for Eof {
    fn try_open(&mut self) -> Result<Option<(Self, ())>, open::Error<'w, Eof>> {
        let wire = Self {
            input: Rc::clone(&self.input),
            thread: self.thread,
        };
        Ok(Some((wire, ())))
    }
}

impl receive::Policy<Eof> for Eof {
    type Batch<'a> = batch::One<&'a [u8]>;
    type Cursor<'w, 'd>
        = recv::Shared<'d>
    where
        'd: 'w;
    type Eof = eof::State;
    type Reserve = reserve::Borrowed;
    type Credit = mode::Enabled;
    type Discard = mode::Disabled;
    type Publication = receive::publication::Raw;

    fn process<'id, 'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Eof>,
        bytes: &'input mut [u8],
        capacity: batch::Grant<'id, 'd, Eof>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Eof>>,
    ) -> batch::Produced<'id, 'd, Self::Batch<'input>>
    where
        'd: 'w,
        'w: 'a + 'input,
    {
        txn.into_wire().observe(bytes);
        {
            let output = capacity.one(&*bytes);
            end.eof();
            output
        }
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Eof>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Eof>>,
    ) -> Option<Self::Cursor<'w, 'd>>
    where
        'd: 'w,
        'w: 'a,
    {
        txn.into_wire().observe(bytes.as_slice());
        {
            let output = Some(bytes.into_shared());
            end.eof();
            output
        }
    }
}

impl failure::Errors<failure::Terminal> for Eof {
    type Error<'d> = usize;
}

impl eof::Eof<Eof> for Eof {
    fn eof<'w, 'd: 'w, ID: Identity + 'w>(
        _: &mut Eof,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Eof>>,
    ) {
        end.terminal(terminal::Terminal::Failed(terminal::Error::from_cause(7)))
    }
}

pub mod contract {
    use std::{cell::Cell, convert::Infallible, pin::Pin};

    use dope_core::{driver::{self, route::{KeyTag, Tag, FrameworkTag, kind}}, io::transfer, random::Seed};
    use dope_manifold::{
        app::{env::Bundle, receive as app_receive},
        network::{
            connection::egress,
            listener::{conn, handler::{self, failures}},
        },
        timing::Throughput,
    };
    use dope_net::tcp::Tcp;
    use dope_test::{
        alloc::Tracker,
        harness::{GUARD, peer::{self, Peer}, signals::{LocalGate, LocalGateRef, Progress}},
        scope::Run,
    };
    use o3::{buffer::{bytes::TryRetain, write::Sink as _}, mem::slot};

    use super::{Buffer, Identity, failure, mode, open, receive, send, terminal, wire};
    use crate::common::{manifold::listener::reached, scenario::case::listener::Listener};

    #[derive(Clone, Copy)]
    pub enum Case {
        Buffered,
        Vectored,
        Consumed,
    }

    impl wire::Spec for Case {
        type Connection<'d, ID: Identity + 'd> = Self;
        type Storage<ID: Identity> = ();
        type Binding<'d, ID: Identity + 'd> = Self;
        type Runtime<'w, 'd, ID: Identity + 'w>
            = Self
        where
            'd: 'w;
        type SendStorage<'d> = Buffer<8>;
        type OpenFailure = failure::Never;
        type TerminalFailure = failure::Never;
        type Bootstrap = Self;
        type Receive = receive::Transparent<mode::Disabled>;
        type Send = Self;
    }

    impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Case, ID> for Case {
        fn try_open(&mut self) -> Result<Option<(Self, Buffer<8>)>, open::Error<'w, Case>> {
            Ok(Some((*self, Buffer::default())))
        }
    }

    impl send::Consume for Buffer<8> {
        fn consume_max(&mut self, max: transfer::Len) {
            let len = self.0.len();
            let used = max.into_raw().min(len);
            self.0.as_mut().copy_within(used.., 0);
            self.0.truncate(len - used);
        }
    }

    impl send::Policy<Case> for Case {
        type Reclaim = send::reclaim::OnSubmit;

        fn send<'input, 'a, 'w: 'a, 'd: 'w + 'input, ID: Identity + 'w, I: send::Source<'input>>(
            mut ready: send::Ready<'a, 'w, 'd, ID, Case>,
            plain: I,
            _: terminal::Send<'_, 'd, terminal::Error<'w, Case>>,
        ) -> send::Handoff<Self::Reclaim>
        where
            Case: 'w,
        {
            let measure = Tracker::begin();
            let mut input = send::progress::Input::new(plain);
            let (case, storage) = ready.parts();
            let close = if input.is_empty() {
                false
            } else {
                match case {
                    Self::Buffered => {
                        storage
                            .0
                            .write_slice(b"retained")
                            .expect("fixed send storage");
                        true
                    }
                    Self::Consumed => {
                        for _ in input.take(usize::MAX) {}
                        false
                    }
                    Self::Vectored => {
                        let first = input.take(usize::MAX).next().expect("first chunk");
                        assert_eq!(first.bytes(), b"ab");
                        storage
                            .0
                            .write_slice(first.bytes())
                            .expect("bounded send storage");
                        for limit in [1, usize::MAX] {
                            for part in input.take(limit) {
                                storage
                                    .0
                                    .write_slice(part.bytes())
                                    .expect("bounded send storage");
                            }
                        }
                        assert!(input.is_empty());
                        assert_eq!(input.remaining(), 0);
                        assert_eq!(storage.0.as_ref(), b"abcdef");
                        true
                    }
                }
            };
            let activity = measure.finish();
            assert_eq!((activity.allocations, activity.deallocations), (0, 0));
            if close {
                ready.submit_transformed::<_, true>(input)
            } else {
                ready.submit_transformed::<_, false>(input)
            }
        }

        fn after_send<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
            mut ready: send::Ready<'a, 'w, 'd, ID, Case>,
            sent: send::Sent,
            _: terminal::Send<'_, 'd, terminal::Error<'w, Case>>,
        ) -> (send::Progress, send::Availability)
        where
            Case: 'w,
        {
            ready.completed(sent);
            (
                ready.submit_buffered::<false>(),
                send::Availability::Unchanged,
            )
        }

        fn settle<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
            mut ready: send::Ready<'a, 'w, 'd, ID, Case>,
            sent: send::Sent,
            _: Option<terminal::Drain<'_, 'w, Case>>,
        ) -> (send::Progress, send::Availability)
        where
            Case: 'w,
        {
            ready.completed(sent);
            let progress = if ready.is_discarded() {
                send::Progress::Discarded
            } else {
                ready.submit_buffered::<true>()
            };
            (progress, send::Availability::Unchanged)
        }

        fn flush<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
            ready: send::Ready<'a, 'w, 'd, ID, Case>,
            _: terminal::Send<'_, 'd, terminal::Error<'w, Case>>,
        ) -> send::Progress
        where
            Case: 'w,
        {
            ready.submit_buffered::<false>()
        }

        fn drain<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
            ready: send::Ready<'a, 'w, 'd, ID, Case>,
            _: Option<terminal::Drain<'_, 'w, Case>>,
        ) -> send::Progress
        where
            Case: 'w,
        {
            ready.submit_buffered::<true>()
        }

        fn close<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
            ready: send::Seal<'a, 'w, 'd, ID, Case>,
            _: terminal::Send<'_, 'd, terminal::Error<'w, Case>>,
        ) -> send::Progress
        where
            Case: 'w,
        {
            ready.idle::<false>()
        }
    }

    struct App<'a> {
        case: Case,
        released: &'a Cell<usize>,
        completed: LocalGateRef<'a>,
    }

    impl<'w, 'd: 'w> handler::Application<'w, 'd, KeyTag<24>> for App<'_> {
        type Conn = ();
        type Build = Infallible;
        type Wire = Case;
        type WireFailure = failures::Close;
        type Egress = &'static [u8];
        type EgressTag = usize;
        type EgressMode = egress::exec::Fallible;
        type Input = app_receive::Borrowed;
        const NOTIFY: bool = true;

        fn connection(self: Pin<&Self>, _: &Seed) -> Result<(), Infallible> { Ok(()) }

        fn build_failed(self: Pin<&mut Self>, cause: Infallible) { match cause {} }

        fn released(
            self: Pin<&mut Self>,
            _: conn::Id<'d, KeyTag<24>>,
            body: slot::Occupied<'_, Self::Egress>,
            index: usize,
            cause: handler::Disposition,
        ) {
            let this = self.get_mut();
            let expected = this.case.input()[index];
            assert_eq!(index, this.released.get());
            assert_eq!(body.as_ptr(), expected.as_ptr());
            assert_eq!(body.len(), expected.len());
            assert!(cause == match this.case {
                Case::Buffered => handler::Disposition::Closed,
                Case::Vectored | Case::Consumed => handler::Disposition::Sent,
            });
            this.released.set(index + 1);
            if matches!(this.case, Case::Consumed) {
                this.completed.hit();
            }
        }

        fn close(
            self: Pin<&mut Self>,
            _: &mut (),
            _: conn::Id<'d, KeyTag<24>>,
        ) {
            assert_eq!(self.released.get(), match self.case {
                Case::Buffered => 0,
                Case::Vectored | Case::Consumed => self.case.input().len(),
            });
        }

        fn retired(
            self: Pin<&mut Self>,
            _: &mut (),
            _: conn::Retired<'_, 'd, KeyTag<24>>,
        ) {
            assert_eq!(self.released.get(), self.case.input().len());
        }

        fn send(
            self: Pin<&mut Self>,
            _: &mut (),
            conn: conn::Ctx<'_, 'w, 'd, KeyTag<24>, Case, Self::Egress, usize, Self::EgressMode>,
            _: &mut driver::Local<'d>,
        ) {
            match self.case {
                Case::Buffered => {
                    assert_eq!(self.released.get(), 0);
                }
                Case::Vectored => {
                    assert_eq!(self.released.get(), 2);
                }
                Case::Consumed => return,
            }
            assert!(conn.is_closing());
            self.completed.hit();
        }

        fn receive<'call, R: TryRetain>(
            self: Pin<&mut Self>,
            _: &mut (),
            mut conn: conn::Ctx<'_, 'w, 'd, KeyTag<24>, Case, Self::Egress, usize, Self::EgressMode>,
            chunk: R,
            driver: &mut driver::Local<'d>,
        ) -> app_receive::Outcome
        where 'w: 'call {
            assert_eq!(chunk.as_ref(), b"x");
            for (index, &bytes) in self.case.input().iter().enumerate() {
                let value = egress::NonEmpty::try_new(bytes).ok().expect("nonempty source");
                let mut place = std::mem::MaybeUninit::uninit();
                let value = slot::Vacant::new(&mut place).insert((value, index));
                conn.admit(value, driver)
                    .ok().expect("native source admission");
            }
            app_receive::Outcome::Continue
        }
    }

    impl Case {
        fn input(self) -> &'static [&'static [u8]] {
            match self {
                Self::Buffered => &[b"keep"],
                Self::Vectored | Self::Consumed => &[b"ab", b"cdef"],
            }
        }

        pub fn run(self) -> Vec<u8> {
            let released = Cell::new(0);
            let completion = LocalGate::new();
            let completed = completion.handle();
            let listener = Listener::new::<1>(Default::default())
                .direct(0)
                .egress(dope_net::link::egress::Config::shared(
                    dope_net::link::egress::Credit::fixed::<2, 0>(),
                ));
            let runtime = listener
                .runtime::<KeyTag<24>, Bundle<Tcp, Case, Throughput>>()
                .expect("wire listener layout");
            let peer = runtime.run(
                <FrameworkTag<kind::Any> as Tag>::ROUTE,
                Run::new(|_, session| {
                    listener.run::<KeyTag<24>, _, Bundle<Tcp, Case, Throughput>, _, _>(
                        session, App { case: self, released: &released, completed }, self,
                        |case| {
                            let peer = Peer::at(case.addr()).try_connect().expect("wire peer");
                            peer.read_wait(Some(GUARD)).expect("peer read timeout");
                            peer.write_all(b"x").expect("wire input");
                            let target = if matches!(self, Self::Consumed) { 2 } else { 1 };
                            reached(case.try_wait(&completed, target), completed.hits(), target);
                            if matches!(self, Self::Consumed) {
                                peer.nonblock(true);
                                assert!(matches!(
                                    peer.read(&mut [0]),
                                    Err(peer::Error::Syscall(cause)) if cause.is_block()
                                ), "local consumption neither transmits nor closes");
                                peer.nonblock(false);
                            }
                            peer
                        },
                    )
                }),
            );
            assert_eq!(released.get(), self.input().len());
            Peer::try_read_all(&peer).expect("wire output after native finish")
        }
    }
}
