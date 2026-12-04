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
    driver::{
        self,
        result::poll,
        retained::flight::{self, cancel},
        route::{Identity, indices},
        schedule::ready::wake,
    },
    io::{fs, transfer},
};
use o3::{alloc::BoxExt, base::num::Epoch, buffer, mem::Return};

use crate::file::read::{
    self, Error, FREE, Meta, Metadata, MetadataError, Read, Request, Slot, Watch,
};

pub(super) enum Active<'d> {
    Open(flight::Flight<'d, kind::Open>),
    Read(flight::Flight<'d, kind::Read>),
    Watch(flight::Flight<'d, kind::Read>),
    Metadata(flight::Flight<'d, Sync>, Box<Scratch>),
}

pub(super) enum Phase<'d> {
    Queued,
    Active { flight: Active<'d>, stopping: bool },
    Done,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Reply {
    Waiting,
    Cancelling,
    Detached,
}

impl<'d> Active<'d> {
    pub(super) fn stop(
        &mut self,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        cancel::Outcome,
        <Backend as admit::Native>::Error<(flight::Echo, admit::Cause<poll::Cause>)>,
    > {
        match self {
            Self::Open(flight) => flight.try_stop(driver),
            Self::Read(flight) | Self::Watch(flight) => flight.try_stop(driver),
            Self::Metadata(flight, _) => flight.try_stop(driver),
        }
    }

    pub(super) fn retire(self, free: &mut Option<Box<Scratch>>) {
        if let Self::Metadata(flight, scratch) = self {
            drop(flight);
            Scratch::release(free, scratch);
        }
    }
}

pub(super) struct Scratch {
    pub(super) output: <Backend as File>::Metadata,
    pub(super) next: Option<Box<Self>>,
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
    open: mem::ManuallyDrop<fs::raw::OpenRequest>,
    directory: mem::ManuallyDrop<fs::raw::OpenRequest<fs::Dir>>,
    pub(super) read: mem::ManuallyDrop<Read<R>>,
    pub(super) watch: mem::ManuallyDrop<Watch<R>>,
    metadata: mem::ManuallyDrop<Metadata>,
}

pub(super) union Results {
    pub(super) open: mem::ManuallyDrop<Result<fs::File, Error>>,
    pub(super) read: mem::ManuallyDrop<Result<transfer::Len, Error>>,
    pub(super) metadata: mem::ManuallyDrop<Result<Meta, MetadataError>>,
}

pub(super) struct Entry<'d, R: Return> {
    index: cell::UnsafeCell<mem::MaybeUninit<indices::SlotIndex>>,
    pub(super) phase: cell::Cell<Phase<'d>>,
    pub(super) waiter: cell::Cell<Option<wake::Waker<'d>>>,
    pub(super) reply: cell::Cell<Reply>,
    kind: cell::Cell<read::raw::Kind>,
    pub(super) input: cell::UnsafeCell<mem::MaybeUninit<Inputs<R>>>,
    pub(super) result: cell::UnsafeCell<mem::MaybeUninit<Results>>,
}

impl<'d, R: Return> Default for Entry<'d, R> {
    fn default() -> Self {
        Self {
            index: cell::UnsafeCell::new(mem::MaybeUninit::uninit()),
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
    pub(super) fn is_done(&self) -> bool {
        // SAFETY: the thread-bound slot cannot mutate during this discriminant-only borrow.
        matches!(unsafe { &*self.phase.as_ptr() }, Phase::Done)
    }

    pub(super) fn initialize(&self, index: indices::SlotIndex) {
        // SAFETY: Port builds these same counted slots before exposing any ticket.
        unsafe { (*self.index.get()).write(index) };
    }

    pub(super) fn insert<O: Request<R>>(&self, mut request: O)
    where
        R::Item: buffer::raw::Target,
    {
        // SAFETY: sealed Input fixes O to the exact union member named by KIND.
        unsafe {
            let input = &raw mut request;
            match O::KIND {
                read::raw::Kind::Read => (*input.cast::<Read<R>>()).prepare(),
                read::raw::Kind::Watch => (*input.cast::<Watch<R>>()).prepare(),
                read::raw::Kind::Open | read::raw::Kind::Directory | read::raw::Kind::Metadata => {}
            }
        }
        // SAFETY: the sealed request is one of Inputs' exact members. All union
        // members start at offset zero; FREE owns this vacant, aligned storage.
        unsafe { (*self.input.get()).as_mut_ptr().cast::<O>().write(request) };
        self.kind.set(O::KIND);
        self.reply.set(Reply::Waiting);
        self.phase.set(Phase::Queued);
    }

    pub(super) fn fail(&self, cause: Error) {
        let result = match self.kind.get() {
            read::raw::Kind::Open | read::raw::Kind::Directory => Results {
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

pub(super) fn discard<const NATURAL: bool, R: Return>(slot: &Slot<'_, '_, R>, done: bool) {
    // SAFETY: the private owning caller removed this operation's phase; Kind
    // and its typed payload were published together in the same fixed slot.
    unsafe {
        match slot.state().kind.get() {
            read::raw::Kind::Open => release::<NATURAL, fs::raw::OpenRequest, R>(slot, done),
            read::raw::Kind::Directory => {
                release::<NATURAL, fs::raw::OpenRequest<fs::Dir>, R>(slot, done)
            }
            read::raw::Kind::Read => release::<NATURAL, Read<R>, R>(slot, done),
            read::raw::Kind::Watch => release::<NATURAL, Watch<R>, R>(slot, done),
            read::raw::Kind::Metadata => release::<NATURAL, Metadata, R>(slot, done),
        }
    }
}

impl<'d, R: Return<Item: buffer::raw::Target>> Entry<'d, R> {
    pub(super) fn submit<ID: Identity>(
        &self,
        slots: &flight::raw::Slots<'d, ID>,
        free: &mut Option<Box<Scratch>>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Active<'d>, Error> {
        // SAFETY: Port initialized every index before exposing this fixed storage.
        let index = unsafe { (*self.index.get()).assume_init_read() };
        let target = driver
            .driver_ref()
            .targets::<ID>()
            .bind(index, Epoch::INITIAL);
        // SAFETY: the caller owns the unsubmitted phase of this exact input.
        // Request and native options stay in this fixed slot until terminal completion.
        unsafe {
            let input = (*self.input.get()).as_mut_ptr();
            match self.kind.get() {
                read::raw::Kind::Open => slots
                    .try_file(&mut *driver, (*input).open.submission(target))
                    .map(Active::Open),
                read::raw::Kind::Directory => slots
                    .try_file(&mut *driver, (*input).directory.submission(target))
                    .map(Active::Open),
                read::raw::Kind::Read => {
                    let (file, output, offset) = (*(*input).read).borrow();
                    let request = fs::Submission::read_at(file.as_fd(), output, *offset, target);
                    slots.try_file(&mut *driver, request).map(Active::Read)
                }
                read::raw::Kind::Watch => {
                    let (watch, output, ()) = (*(*input).watch).borrow();
                    let request = fs::Submission::watch(watch, output, target);
                    slots.try_file(&mut *driver, request).map(Active::Watch)
                }
                read::raw::Kind::Metadata => {
                    let mut scratch = Scratch::acquire(free)?;
                    let request = fs::Submission::metadata(
                        (&(*input).metadata).0.as_fd(),
                        &mut scratch.output,
                        target,
                    );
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
