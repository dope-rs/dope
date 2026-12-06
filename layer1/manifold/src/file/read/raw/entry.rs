use std::{cell, mem, os::fd::AsFd as _};

use dope_core::{
    Backend,
    dope_sys::{
        engine::admit,
        io::{
            file::File,
            reactor::event::kind::{self, Sync},
        },
    },
    driver::{self, retained::flight, route::Identity, schedule::ready::wake},
    io::{fs, transfer},
};
use o3::{alloc::BoxExt, base::num::Epoch, buffer, depot, mem::Return};

use crate::file::read::{
    self, Error, FREE, Meta, Metadata, MetadataError, Read, Request, Slot, Ticket, Watch,
    sealed::requests,
};

pub(in crate::file::read) enum Active<'d> {
    Open(flight::Flight<'d, kind::Open>),
    Read(flight::Flight<'d, kind::Read>),
    Watch(flight::Flight<'d, kind::Read>),
    Metadata(flight::Flight<'d, Sync>, Box<Scratch>),
}

pub(in crate::file::read) enum Phase<'d> {
    Queued,
    Active { flight: Active<'d>, stopping: bool },
    Done,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::file::read) enum Reply {
    Waiting,
    Cancelling,
    Detached,
}

impl<'d> Active<'d> {
    pub(in crate::file::read) fn stop(
        &mut self,
        driver: &mut driver::Local<'d>,
    ) -> Result<admit::Cancelled, admit::Error<crate::CancelRejection>> {
        match self {
            Self::Open(flight) => flight.try_cancel(driver),
            Self::Read(flight) | Self::Watch(flight) => flight.try_cancel(driver),
            Self::Metadata(flight, _) => flight.try_cancel(driver),
        }
    }

    pub(super) fn retire(self, free: &mut Option<Box<Scratch>>) {
        if let Self::Metadata(flight, scratch) = self {
            drop(flight);
            Scratch::release(free, scratch);
        }
    }
}

pub(in crate::file::read) struct Scratch {
    pub(super) output: <Backend as File>::Metadata,
    pub(in crate::file::read) next: Option<Box<Self>>,
}

impl Scratch {
    fn acquire(free: &mut Option<Box<Self>>) -> Result<Box<Self>, Error> {
        match free.take() {
            Some(mut scratch) => {
                *free = scratch.next.take();
                Ok(scratch)
            }
            None => BoxExt::try_new(Self {
                output: <Backend as File>::Metadata::UNINIT,
                next: None,
            })
            .map_err(Error::Allocation),
        }
    }

    pub(super) fn release(free: &mut Option<Box<Self>>, mut scratch: Box<Self>) {
        scratch.next = free.take();
        *free = Some(scratch);
    }
}

pub(super) union Inputs<R: Return> {
    open: mem::ManuallyDrop<fs::raw::OpenRequest<()>>,
    pub(super) read: mem::ManuallyDrop<Read<R>>,
    pub(super) watch: mem::ManuallyDrop<Watch<R>>,
    metadata: mem::ManuallyDrop<Metadata>,
}

pub(super) union Results {
    pub(super) open: mem::ManuallyDrop<Result<fs::File, Error>>,
    pub(super) read: mem::ManuallyDrop<Result<transfer::Len, Error>>,
    pub(super) metadata: mem::ManuallyDrop<Result<Meta, MetadataError>>,
}

pub(in crate::file::read) struct Entry<'d, R: Return> {
    pub(in crate::file::read) phase: cell::Cell<Phase<'d>>,
    pub(in crate::file::read) waiter: cell::Cell<Option<wake::Waker<'d>>>,
    pub(in crate::file::read) reply: cell::Cell<Reply>,
    kind: cell::Cell<read::raw::Kind>,
    pub(super) input: cell::UnsafeCell<mem::MaybeUninit<Inputs<R>>>,
    pub(super) result: cell::UnsafeCell<mem::MaybeUninit<Results>>,
}

impl<R: Return> Default for Entry<'_, R> {
    fn default() -> Self {
        Self {
            phase: cell::Cell::new(Phase::Queued),
            waiter: cell::Cell::new(None),
            reply: cell::Cell::new(Reply::Detached),
            kind: cell::Cell::new(read::raw::Kind::Open),
            input: cell::UnsafeCell::new(mem::MaybeUninit::uninit()),
            result: cell::UnsafeCell::new(mem::MaybeUninit::uninit()),
        }
    }
}

impl<'d, R: Return> Entry<'d, R> {
    /// # Safety
    /// This exact ticket just observed Done without an intervening driver call.
    pub(in crate::file::read) unsafe fn complete<O: Request<R>>(
        ticket: Ticket<'_, 'd, O, R>,
    ) -> O::Output {
        let entry = ticket.slot.state();
        // SAFETY: the original terminal completion initialized this O's result
        // and ended native access; this ticket is its sole consuming owner.
        let (request, result) = unsafe {
            (
                (*entry.input.get()).as_ptr().cast::<O>().read(),
                (*entry.result.get()).as_ptr().cast::<O::Result>().read(),
            )
        };
        ticket.slot.push::<FREE>(());
        mem::forget(ticket);
        unsafe { request.complete(result) }
    }

    pub(in crate::file::read) fn is_done(&self) -> bool {
        // SAFETY: the thread-bound slot cannot mutate during this discriminant-only borrow.
        matches!(unsafe { &*self.phase.as_ptr() }, Phase::Done)
    }

    pub(in crate::file::read) fn insert<O: Request<R>>(
        &self,
        request: O,
        waiter: Option<wake::Waker<'d>>,
    ) where
        R::Item: buffer::raw::Target,
    {
        // SAFETY: O is the sealed kind's union member. All OpenRequest<T> use the same
        // repr(C) fields and vary only in their PhantomData. This vacant slot holds no input.
        unsafe {
            let input = (*self.input.get()).as_mut_ptr();
            input.cast::<O>().write(request);
            match O::KIND {
                read::raw::Kind::Read => (*(*input).read).prepare(),
                read::raw::Kind::Watch => (*(*input).watch).prepare(),
                read::raw::Kind::Open | read::raw::Kind::Metadata => {}
            }
        }
        self.kind.set(O::KIND);
        self.waiter.set(waiter);
        self.reply.set(Reply::Waiting);
        self.phase.set(Phase::Queued);
    }

    pub(in crate::file::read) fn fail(&self, cause: Error) {
        let result = match self.kind.get() {
            read::raw::Kind::Open => Results {
                open: mem::ManuallyDrop::new(Err(cause)),
            },
            read::raw::Kind::Read | read::raw::Kind::Watch => Results {
                read: mem::ManuallyDrop::new(Err(cause)),
            },
            read::raw::Kind::Metadata => Results {
                metadata: mem::ManuallyDrop::new(Err(MetadataError::Operation(cause))),
            },
        };
        // SAFETY: this unsubmitted or native-quiescent operation has no prior result.
        unsafe { (*self.result.get()).write(result) };
    }

    pub(in crate::file::read) fn discard<const NATURAL: bool>(slot: &Slot<'_, 'd, R>, done: bool) {
        // SAFETY: the owning caller removed this operation's phase; kind and payload
        // were published together in this slot. Only Done has an initialized result.
        unsafe {
            match slot.state().kind.get() {
                read::raw::Kind::Open => {
                    release::<NATURAL, fs::raw::OpenRequest<()>, R>(slot, done)
                }
                read::raw::Kind::Read => release::<NATURAL, Read<R>, R>(slot, done),
                read::raw::Kind::Watch => release::<NATURAL, Watch<R>, R>(slot, done),
                read::raw::Kind::Metadata => release::<NATURAL, Metadata, R>(slot, done),
            }
        }
    }
}

unsafe fn release<const NATURAL: bool, O: Request<R>, R: Return>(
    slot: &Slot<'_, '_, R>,
    done: bool,
) {
    let entry = slot.state();
    // SAFETY: the caller selected the exact sealed member under terminal or
    // unsubmitted authority. Done alone permits reading the native result.
    let input = unsafe { (*entry.input.get()).as_ptr().cast::<O>().read() };
    let result = if done {
        Some(unsafe { (*entry.result.get()).as_ptr().cast::<O::Result>().read() })
    } else {
        None
    };
    slot.push::<FREE>(());
    if !NATURAL {
        drop(input);
    }
    drop(result);
}

impl<'d, R: Return<Item: buffer::raw::Target>> Entry<'d, R> {
    pub(in crate::file::read) fn submit<ID: Identity>(
        slot: &Slot<'_, 'd, R>,
        slots: &flight::raw::Slots<'d, ID>,
        free: &mut Option<Box<Scratch>>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Active<'d>, Error> {
        // SAFETY: Port sized this fixed store from its admitted route capacity.
        // Its resident slot index is strictly below that count and fits the route mask.
        let index = unsafe { depot::raw::Compact::from_raw(slot.index() as u32) };
        let target = driver
            .driver_ref()
            .targets::<ID>()
            .bind(index, Epoch::INITIAL);
        // SAFETY: the caller owns the unsubmitted phase of this exact input.
        // Request and native options stay in this fixed slot until terminal completion.
        unsafe {
            let entry = slot.state();
            let input = (*entry.input.get()).as_mut_ptr();
            match entry.kind.get() {
                read::raw::Kind::Open => slots
                    .try_file(&mut *driver, (*input).open.submission(target))
                    .map(Active::Open),
                read::raw::Kind::Read => {
                    let (file, output, offset) = requests::borrow(&mut *(*input).read);
                    let request = fs::Submission::read_at(file.as_fd(), output, *offset, target);
                    slots.try_file(&mut *driver, request).map(Active::Read)
                }
                read::raw::Kind::Watch => {
                    let (watch, output, ()) = requests::borrow(&mut *(*input).watch);
                    let request = fs::Submission::watch(watch, output, target);
                    slots.try_file(&mut *driver, request).map(Active::Watch)
                }
                read::raw::Kind::Metadata => {
                    let mut scratch = Scratch::acquire(free)?;
                    let metadata = &(*input).metadata;
                    let request =
                        fs::Submission::metadata(metadata.0.as_fd(), &mut scratch.output, target);
                    match slots.try_file(&mut *driver, request) {
                        Ok(flight) => Ok(Active::Metadata(flight, scratch)),
                        Err(cause) => {
                            Scratch::release(free, scratch);
                            Err(cause)
                        }
                    }
                }
            }
            .map_err(Error::Submission)
        }
    }
}
