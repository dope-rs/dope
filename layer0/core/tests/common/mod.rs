use dope::{queue, timer};
use dope_sys::ring;
use std::{cell, net, num};

pub const NOW: timer::Tick = timer::Tick::new(0);

pub struct Setup {
    pub listener: net::TcpListener,
    pub at: net::SocketAddr,
}

impl Setup {
    pub const fn plan<const E: usize, const R: usize, const F: u32>() -> ring::Plan {
        const {
            use dope_sys::ring::Depth;
            ring::Plan {
                entries: Depth::fixed::<E>(),
                returns: Depth::fixed::<R>(),
                files: num::NonZeroU32::new(F).expect("nonzero file table"),
            }
        }
    }

    #[track_caller]
    pub fn room<const N: u32, const S: u32>() -> queue::Room {
        let count = const { num::NonZeroU32::new(N).expect("nonzero page count") };
        let size = const { num::NonZeroU32::new(S).expect("nonzero page size") };
        queue::Room::new(count, size).expect("reserve page storage")
    }

    #[track_caller]
    pub fn slots<'q, 'd, C: queue::Count>(
        ring: &'q mut queue::Ring<'d, impl ring::raw::Kernel>,
    ) -> queue::Slots<'q, 'd, C> {
        ring.room().expect("space for the requested submissions")
    }

    #[track_caller]
    pub fn door() -> Self {
        use std::net::Ipv4Addr;
        let listener = net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind TCP listener");
        let at = listener.local_addr().expect("bound TCP address");
        Self { listener, at }
    }

    #[track_caller]
    pub fn pair(&self) -> (net::TcpStream, net::TcpStream) {
        let peer = net::TcpStream::connect(self.at).expect("connect TCP peer");
        (self.listener.accept().expect("accept TCP peer").0, peer)
    }

    #[track_caller]
    pub fn dir(tag: &str) -> dope_test::Dir {
        dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), tag)
    }
}

/// the shutdown of a connection, which may land beside what a test waits for
pub struct End;

impl queue::Field for End {
    const ID: u8 = 99;
}

thread_local! {
    static ENDS: cell::Cell<u32> = const { cell::Cell::new(0) };
}

impl End {
    fn read<'q>(event: queue::Event<'q, '_, queue::Zero>) -> Option<queue::Opened<'q>> {
        use dope::queue::Shut;
        let (done, _) = event.once::<Self, Shut>().ok()?;
        let (_, _, opened) = done.read();
        ENDS.set(ENDS.get() - 1);
        Some(opened)
    }

    #[track_caller]
    pub fn land<'q, 'd, F, T, S>(
        result: Option<(queue::Receipt<'q, 'd, F, T>, S)>,
    ) -> queue::Receipt<'q, 'd, F, T> {
        result
            .expect("next completion matches the field and operation")
            .0
    }

    #[track_caller]
    pub fn done<'q, 'd, F, T, S>(
        _: queue::Flight<T>,
        result: Option<(queue::Receipt<'q, 'd, F, T>, S)>,
    ) -> queue::Receipt<'q, 'd, F, T> {
        Self::land(result)
    }

    /// the next completion that is not a shutdown
    pub fn wait<'r, 'd, K: ring::raw::Kernel>(
        ring: &'r mut queue::Ring<'d, K>,
    ) -> queue::Batch<'r, 'd, queue::Zero, K> {
        loop {
            let mut batch = ring.batch::<queue::Zero>();
            match batch.front().map(Self::read) {
                Some(Some(_)) => {}
                Some(None) => return ring.batch(),
                None => ring.enter(NOW, timer::Due::NONE),
            }
        }
    }

    pub fn ask<'d, K: ring::raw::Kernel>(ring: &mut queue::Ring<'d, K>, slot: queue::Slot<'d>) {
        use dope::queue::One;
        let _ = Setup::slots::<One>(ring).end::<Self>(slot, 0);
        ENDS.set(ENDS.get() + 1);
    }

    /// waits until every shutdown has landed
    pub fn over<K: ring::raw::Kernel>(ring: &mut queue::Ring<'_, K>) {
        while ENDS.get() != 0 {
            let mut batch = ring.batch::<queue::Zero>();
            match batch.front().map(Self::read) {
                Some(landed) => {
                    let _ = landed.expect("only shutdown completions remain");
                }
                None => ring.enter(NOW, timer::Due::NONE),
            }
        }
    }
}

/// how many pages this process has faulted in
pub struct Pages(pub libc::c_long);

impl Pages {
    pub fn now() -> Self {
        use libc::rusage;
        use std::mem::MaybeUninit;
        let mut usage = MaybeUninit::<rusage>::uninit();
        // SAFETY: a complete usage record on success
        unsafe {
            use libc::{RUSAGE_SELF, getrusage};
            assert_eq!(getrusage(RUSAGE_SELF, usage.as_mut_ptr()), 0);
            Self(usage.assume_init().ru_minflt)
        }
    }
}
