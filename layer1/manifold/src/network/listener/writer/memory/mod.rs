use o3::buffer::storage;
use std::{mem, pin, ptr};

use crate::network::{
    conn::{
        egress::{exec, reserve::demand},
        pool::{Key, Physical},
    },
    listener,
};
use dope_core::{
    dope_sys::io::socket::msg,
    driver::{
        self,
        route::{Identity, table},
        schedule::ready,
    },
    io::transfer,
};
use dope_net::link::egress::data::{self, position};
use o3::{
    alloc::{self, array},
    base::num::bounded,
    buffer::resident,
    depot::{
        arena::pool::{self, recycle},
        capacity,
    },
};

pub(in crate::network::listener) mod direct;
pub(in crate::network::listener) mod geometry;
pub(in crate::network::listener) mod raw;
pub(in crate::network::listener) mod release;
pub(in crate::network::listener) use release::Claim;

pub(in crate::network::listener) const WRITE_BUF_CAP: usize = 16 * 1024;
pub(in crate::network::listener) type Frame<'d, B, K> =
    Flight<(B, mem::MaybeUninit<K>), <B as data::raw::Payload<'d>>::Position>;
pub(in crate::network::listener) type HeaderSlot = release::Lease<Header>;

/// Byte length proven to fit one listener header owner.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::network::listener) struct Len(transfer::Len);

/// A positive length bounded by its fixed header owner.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::network::listener) struct NonZero(transfer::NonZero);

impl NonZero {
    pub(in crate::network::listener) const fn transfer(self) -> transfer::NonZero {
        self.0
    }
}

impl Len {
    pub(in crate::network::listener) const fn transfer(self) -> transfer::Len {
        self.0
    }

    pub(in crate::network::listener) const fn nonempty(self) -> Option<NonZero> {
        match self.0.nonzero() {
            Some(len) => Some(NonZero(len)),
            None => None,
        }
    }
}

impl From<bounded::raw::U32<0, { WRITE_BUF_CAP as u32 }>> for Len {
    fn from(written: bounded::raw::U32<0, { WRITE_BUF_CAP as u32 }>) -> Self {
        Self(transfer::Len::from(written.widen()))
    }
}

/// One address-stable listener response header buffer.
#[pin_project::pin_project(!Unpin)]
pub(in crate::network::listener) struct Header {
    pub(in crate::network::listener) bytes: [mem::MaybeUninit<u8>; WRITE_BUF_CAP],
}

impl Header {
    fn new() -> Self {
        Self {
            bytes: [mem::MaybeUninit::uninit(); WRITE_BUF_CAP],
        }
    }

    pub(in crate::network::listener) fn as_slice(self: pin::Pin<&Self>) -> &[mem::MaybeUninit<u8>] {
        &self.get_ref().bytes
    }
}

/// Pinned retention for one active direct send.
#[pin_project::pin_project(!Unpin)]
pub(in crate::network::listener) struct Flight<B, P: position::State> {
    #[pin]
    pub(in crate::network::listener) header: Header,
    pub(in crate::network::listener) source: mem::MaybeUninit<B>,
    pub(in crate::network::listener) position: mem::MaybeUninit<P>,
    pub(in crate::network::listener) iovecs: [mem::MaybeUninit<msg::Iovec>; listener::IOV_CAP],
    pub(in crate::network::listener) message: mem::MaybeUninit<msg::Header>,
}

impl<B, P: position::State> Flight<B, P> {
    fn new() -> Self {
        Self {
            header: Header::new(),
            source: mem::MaybeUninit::uninit(),
            position: mem::MaybeUninit::uninit(),
            iovecs: [mem::MaybeUninit::uninit(); listener::IOV_CAP],
            message: mem::MaybeUninit::uninit(),
        }
    }
}

pub(in crate::network::listener) enum Supply<T, G> {
    Fixed(array::raw::Block<raw::Home<T>, capacity::Count>),
    Shared(G),
}

pub(in crate::network::listener) struct Arena<'d, ID: Identity, B: data::raw::Payload<'d>, K: Copy>
{
    pub(in crate::network::listener) direct:
        Supply<Frame<'d, B, K>, release::Gate<'d, raw::Home<Frame<'d, B, K>>, ID>>,
    pub(in crate::network::listener) headers: release::Gate<'d, Header, ID>,
}

impl<'d, ID: Identity, B: data::raw::Payload<'d>, K: Copy> Arena<'d, ID, B, K> {
    pub(in crate::network::listener) fn try_new<M: exec::Mode>(
        shape: geometry::Geometry<M>,
        lanes: table::Capacity,
        driver: driver::Reference<'d>,
    ) -> Result<(Self, demand::Setup<listener::Reserve<M>>), alloc::Error> {
        let (setup, direct, headers) = shape.into_parts();
        let home = || raw::Home::new(Flight::new());
        let store = match direct {
            Some(count) if count.get() == lanes.count().raw() => {
                Supply::Fixed(array::raw::Block::try_new(lanes.count(), ())?.repeat_with(home))
            }
            count => Supply::Shared(recycle::Store::try_from_fn(
                capacity::Count::new(count.map_or(0, |count| count.get())),
                |_| home(),
            )?),
        };
        let (count, h_lanes) = match headers {
            Some(count) => (count.get(), Some(lanes)),
            None => (0, None),
        };
        let headers = recycle::Store::try_from_fn(capacity::Count::new(count), |_| Header::new())?;
        let direct = match store {
            Supply::Fixed(cells) => Supply::Fixed(cells),
            Supply::Shared(store) => Supply::Shared(release::Gate::try_new(
                store,
                driver,
                direct.map(|_| lanes),
            )?),
        };
        let headers = release::Gate::try_new(headers, driver, h_lanes)?;
        Ok((Self { direct, headers }, setup))
    }
}

impl<'d, ID: Identity, B: data::raw::Payload<'d>, K: Copy> Arena<'d, ID, B, K> {
    /// # Safety
    /// The key is this arena's original admitted connection vacancy.
    pub(in crate::network::listener) unsafe fn home(
        &self,
        key: Key<'d, ID>,
    ) -> Option<ptr::NonNull<raw::Home<Frame<'d, B, K>>>> {
        let Supply::Fixed(cells) = &self.direct else {
            return None;
        };
        Some(ptr::NonNull::from(unsafe {
            cells.get_unchecked(key.lane().index().get() as usize)
        }))
    }

    pub(in crate::network::listener) fn cancel_header(
        &self,
        lane: Physical<'d, ID>,
        target: ready::Target<'d>,
    ) {
        if let Some(member) = self.headers.member(lane) {
            unsafe { self.headers.cancel(member, target) };
        }
    }

    pub(in crate::network::listener) fn cancel_direct(
        &self,
        lane: Physical<'d, ID>,
        target: ready::Target<'d>,
    ) -> bool {
        let Supply::Shared(gate) = &self.direct else {
            return true;
        };
        let Some(member) = gate.member(lane) else {
            return false;
        };
        unsafe { gate.cancel(member, target) };
        true
    }

    pub(in crate::network::listener) fn cancel_wait(
        &self,
        lane: Physical<'d, ID>,
        target: ready::Target<'d>,
    ) -> bool {
        let direct = self.cancel_direct(lane, target);
        self.cancel_header(lane, target);
        direct
    }

    pub(in crate::network::listener) fn release(
        &self,
        slot: raw::DirectSlot<'d, B, K>,
    ) -> Option<ptr::NonNull<raw::Home<Frame<'d, B, K>>>> {
        match &self.direct {
            Supply::Fixed(_) => Some(slot.home),
            Supply::Shared(gate) => {
                let entry = slot
                    .home
                    .cast::<pool::raw::Entry<raw::Home<Frame<'d, B, K>>>>();
                gate.wake(release::Lease { entry });
                None
            }
        }
    }
}

const _: () = {
    assert!(
        mem::size_of::<
            Flight<(storage::Shared<resident::State<'_>>, mem::MaybeUninit<()>), position::Saved>,
        >() == mem::size_of::<
            Flight<(storage::Shared<resident::State<'_>>, mem::MaybeUninit<()>), ()>,
        >() + mem::size_of::<position::Saved>()
    );
    assert!(mem::size_of::<Len>() == mem::size_of::<transfer::Len>());
    assert!(mem::size_of::<NonZero>() == mem::size_of::<Len>());
    assert!(mem::size_of::<Option<NonZero>>() == mem::size_of::<Len>());
    assert!(mem::size_of::<Header>() == WRITE_BUF_CAP);
    assert!(mem::align_of::<Header>() == mem::align_of::<u8>());
    assert!(mem::size_of::<HeaderSlot>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Claim<HeaderSlot>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<listener::raw::Owned>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<listener::raw::Owned>>() == 2 * mem::size_of::<usize>());
};
