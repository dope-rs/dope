use std::{
    cell::Cell,
    convert::Infallible,
    io::{Read as _, Write as _},
    marker::PhantomData,
    net::{SocketAddr, UdpSocket},
    ops::ControlFlow,
    os::{fd::AsFd, unix::net::UnixStream},
    pin::Pin,
    task::Poll,
};

use dope_core::{
    driver::{self, route::KeyTag, schedule, settings},
    executor::{self, raw, root},
    io::{event::Selected, fd::handles::Descriptor, recv::Lease},
};

pub struct Source<'a> {
    pub reader: UnixStream,
    pub observed: &'a Cell<usize>,
}

impl AsFd for Source<'_> {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        self.reader.as_fd()
    }
}

impl executor::Startup for Source<'_> {
    type Error = Infallible;

    fn observed(&self, _: executor::Requested<Self>) -> ControlFlow<()> {
        let mut byte = [0];
        (&self.reader).read_exact(&mut byte).expect("control byte");
        assert_eq!(byte, *b"c");
        self.observed.set(self.observed.get() + 1);
        ControlFlow::Continue(())
    }
}

pub struct Receiving<'a, 'd> {
    pub sockets: [Descriptor<'d>; 2],
    pub held: &'a [Cell<Option<Lease<'d>>>; 2],
    pub received: &'a Cell<usize>,
    pub recycled: &'a Cell<*const u8>,
}

impl<'d> raw::Layout<'d> for Receiving<'_, 'd> {
    type Scope = PhantomData<KeyTag<1>>;
    type ParkPlan = ();
}

// SAFETY: both descriptors and their route remain with this installed owner.
// The first two deliveries retain the exact pool leases; subsequent ones drop them.
unsafe impl<'d> raw::App<'d> for Receiving<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<1>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: raw::Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> ControlFlow<raw::Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            Selected::RecvData(member) => member,
            other => return ControlFlow::Break(other.into_dispatch()),
        };
        let (done, _) = member.take();
        let (_, _, data) = done.into_parts();
        let index = this.received.get();
        if index < 2 {
            assert_eq!(data.as_slice(), b"h");
            assert!(this.held[index].replace(Some(data)).is_none());
        } else {
            assert!(index < 4);
            assert_eq!(data.as_slice(), b"r");
            assert_eq!(data.as_slice().as_ptr(), this.recycled.get());
        }
        this.received.set(index + 1);
        ControlFlow::Continue(())
    }
}

pub struct Progress<'a, 'd> {
    pub peer: UdpSocket,
    pub addresses: [SocketAddr; 2],
    pub signal: &'a mut UnixStream,
    pub held: &'a [Cell<Option<Lease<'d>>>; 2],
    pub received: &'a Cell<usize>,
    pub observed: &'a Cell<usize>,
    pub recycled: &'a Cell<*const u8>,
    pub phase: u8,
    pub signals: usize,
    pub turns: usize,
}

impl<'d> root::Root<'d> for Progress<'_, 'd> {
    type Output = ();

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<()> {
        let (this, wake, _, _) = context.into_parts();
        let this = this.get_mut();
        this.turns += 1;
        assert!(
            this.turns <= 128,
            "blocked reads must allow control progress"
        );
        let received = this.received.get();
        match this.phase {
            0 => {
                assert_eq!(
                    this.peer
                        .send_to(b"h", this.addresses[0])
                        .expect("first hold"),
                    1
                );
                this.phase = 1;
            }
            1 if received == 1 => {
                assert_eq!(
                    this.peer
                        .send_to(b"h", this.addresses[0])
                        .expect("second hold"),
                    1
                );
                this.phase = 2;
            }
            2 if received == 2 => {
                for address in this.addresses {
                    assert_eq!(
                        this.peer.send_to(b"r", address).expect("blocked receive"),
                        1
                    );
                }
                this.phase = 3;
            }
            3 => {
                assert_eq!(received, 2);
                this.signal.write_all(b"c").expect("control readiness");
                this.signals = 1;
                this.phase = 4;
            }
            4 => {
                assert_eq!(received, 2, "both pool buffers remain retained");
                let observed = this.observed.get();
                if observed == 4 {
                    let first = this.held[0].take().expect("first retained buffer");
                    this.recycled.set(first.as_slice().as_ptr());
                    drop(first);
                    this.phase = 5;
                } else if observed == this.signals {
                    this.signal.write_all(b"c").expect("next control readiness");
                    this.signals += 1;
                }
            }
            5 if received == 4 => {
                assert_eq!(this.observed.get(), 4);
                drop(this.held[1].take().expect("second buffer stayed retained"));
                return Poll::Ready(());
            }
            _ => {}
        }
        wake.wake();
        Poll::Pending
    }
}
