use std::{cell, mem, ops::ControlFlow, os::fd::AsFd as _, ptr};

use dope_core::{
    Backend, Errno,
    dope_sys::{
        engine::admit,
        io::{
            file::{File, Kind},
            reactor::event::kind::{self, Sync},
        },
    },
    driver::{self, retained::flight, route::Identity, schedule::ready::wake},
    io::{fs, transfer},
};
use o3::{alloc::BoxExt, base::num::Epoch, buffer, depot, mem::Return};

use crate::file::read::{
    self, Error, FREE, Inspect, Meta, Metadata, MetadataError, OpenError, Read, Request, Slot,
    Ticket, Watch, sealed::requests,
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
    open: mem::ManuallyDrop<fs::raw::OpenRequest>,
    pub(super) read: mem::ManuallyDrop<Read<R>>,
    pub(super) watch: mem::ManuallyDrop<Watch<R>>,
    metadata: mem::ManuallyDrop<fs::File>,
}

pub(super) union Results {
    pub(super) open: mem::ManuallyDrop<Result<fs::File, Error>>,
    pub(super) read: mem::ManuallyDrop<Result<transfer::Len, Error>>,
    pub(super) metadata: mem::ManuallyDrop<Result<Meta, MetadataError>>,
    pub(super) stat: mem::ManuallyDrop<Result<(Kind, fs::Len), MetadataError>>,
}

pub(in crate::file::read) struct Entry<'d, R: Return> {
    pub(in crate::file::read) phase: cell::Cell<Phase<'d>>,
    pub(in crate::file::read) waiter: cell::Cell<Option<wake::Waker<'d>>>,
    pub(in crate::file::read) reply: cell::Cell<Reply>,
    pub(super) kind: cell::Cell<read::raw::Kind>,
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
        let (request, result) = unsafe { ticket.slot.state().take::<O>() };
        Self::free(ticket);
        unsafe { request.complete(result) }
    }

    unsafe fn take<O: Request<R>>(&self) -> (O, O::Result) {
        // SAFETY: the caller owns the input and initialized terminal result of O.
        unsafe {
            (
                (*self.input.get()).as_ptr().cast::<O>().read(),
                (*self.result.get()).as_ptr().cast::<O::Result>().read(),
            )
        }
    }

    /// # Safety
    /// This ticket owns the terminal result and the slot's current input.
    pub(in crate::file::read) unsafe fn finish_open(
        ticket: Ticket<'_, 'd, Inspect, R>,
        retry: &mut Option<fs::raw::OpenRequest>,
    ) -> Result<Option<(fs::File, Kind, fs::Len)>, OpenError> {
        use crate::file::read::raw::input::Stat;

        let entry = ticket.slot.state();
        if entry.is_inspect() {
            // SAFETY: this Inspect transferred its descriptor to the completed metadata phase.
            let (Stat(file), result) = unsafe { entry.take::<Stat>() };
            Self::free(ticket);
            let (kind, length) = result.map_err(OpenError::Metadata)?;
            return Ok(Some((file, kind, length)));
        }
        // SAFETY: a completed Inspect that never transitioned still owns its original request.
        let (request, result) = unsafe { Self::complete(ticket) };
        match result {
            Err(Error::System(Errno::NOT_FOUND)) if request.has_suffix() => {
                *retry = Some(request);
                Ok(None)
            }
            Err(cause) => Err(OpenError::Open(cause)),
            Ok(_) => Err(OpenError::Closed),
        }
    }

    /// # Safety
    /// The matching open completion ended access to this exact input.
    pub(super) unsafe fn opened(
        &self,
        result: Result<fs::File, Error>,
        accept: bool,
    ) -> ControlFlow<()> {
        match result {
            Ok(file)
                if matches!(self.kind.get(), read::raw::Kind::Inspect)
                    && self.reply.get() == Reply::Waiting
                    && accept =>
            {
                // SAFETY: this completed Inspect owns only the open input. The same slot
                // takes the descriptor before publishing the queued metadata continuation.
                unsafe {
                    let input = (*self.input.get()).as_mut_ptr();
                    ptr::drop_in_place(ptr::addr_of_mut!((*input).open).cast::<Inspect>());
                    ptr::addr_of_mut!((*input).metadata).write(mem::ManuallyDrop::new(file));
                }
                self.kind.set(read::raw::Kind::Stat);
                ControlFlow::Continue(())
            }
            result => {
                // SAFETY: Open and Inspect both expect the same terminal open result.
                unsafe {
                    (*self.result.get()).write(Results {
                        open: mem::ManuallyDrop::new(result),
                    });
                }
                ControlFlow::Break(())
            }
        }
    }

    fn free<O: Request<R>>(ticket: Ticket<'_, 'd, O, R>) {
        ticket.slot.push::<FREE>(());
        mem::forget(ticket);
    }

    pub(in crate::file::read) fn is_done(&self) -> bool {
        // SAFETY: the thread-bound slot cannot mutate during this discriminant-only borrow.
        matches!(unsafe { &*self.phase.as_ptr() }, Phase::Done)
    }

    pub(super) fn is_inspect(&self) -> bool {
        matches!(self.kind.get(), read::raw::Kind::Stat)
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
                read::raw::Kind::Open
                | read::raw::Kind::Inspect
                | read::raw::Kind::Metadata
                | read::raw::Kind::Stat => {}
            }
        }
        self.kind.set(O::KIND);
        self.waiter.set(waiter);
        self.reply.set(Reply::Waiting);
        self.phase.set(Phase::Queued);
    }

    pub(in crate::file::read) fn fail(&self, cause: Error) {
        let result = match self.kind.get() {
            read::raw::Kind::Open | read::raw::Kind::Inspect => Results {
                open: mem::ManuallyDrop::new(Err(cause)),
            },
            read::raw::Kind::Read | read::raw::Kind::Watch => Results {
                read: mem::ManuallyDrop::new(Err(cause)),
            },
            read::raw::Kind::Metadata => Results {
                metadata: mem::ManuallyDrop::new(Err(MetadataError::Operation(cause))),
            },
            read::raw::Kind::Stat => Results {
                stat: mem::ManuallyDrop::new(Err(MetadataError::Operation(cause))),
            },
        };
        // SAFETY: this unsubmitted or native-quiescent operation has no prior result.
        unsafe { (*self.result.get()).write(result) };
    }

    pub(in crate::file::read) fn discard<const NATURAL: bool>(slot: &Slot<'_, 'd, R>, done: bool) {
        use crate::file::read::raw::input::Stat;

        // SAFETY: the owning caller removed this operation's phase; kind and payload
        // were published together in this slot. Only Done has an initialized result.
        unsafe {
            match slot.state().kind.get() {
                read::raw::Kind::Open => release::<NATURAL, fs::raw::OpenRequest, R>(slot, done),
                read::raw::Kind::Inspect => release::<NATURAL, Inspect, R>(slot, done),
                read::raw::Kind::Read => release::<NATURAL, Read<R>, R>(slot, done),
                read::raw::Kind::Watch => release::<NATURAL, Watch<R>, R>(slot, done),
                read::raw::Kind::Metadata => release::<NATURAL, Metadata, R>(slot, done),
                read::raw::Kind::Stat => release::<NATURAL, Stat, R>(slot, done),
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
        use dope_core::io::fs::raw::Submit;

        let submit = Submit::new(slots);

        // SAFETY: the caller owns the unsubmitted phase of this exact input.
        // Request and native options stay in this fixed slot until terminal completion.
        unsafe {
            let entry = slot.state();
            let input = (*entry.input.get()).as_mut_ptr();
            match entry.kind.get() {
                read::raw::Kind::Open | read::raw::Kind::Inspect => submit
                    .try_open(&mut *driver, &(*input).open, target)
                    .map(Active::Open),
                read::raw::Kind::Read => {
                    let (file, output, offset) = requests::borrow(&mut *(*input).read);
                    submit
                        .try_read_at(&mut *driver, file.as_fd(), output, *offset, target)
                        .map(Active::Read)
                }
                read::raw::Kind::Watch => {
                    let (watch, output, ()) = requests::borrow(&mut *(*input).watch);
                    submit
                        .try_watch(&mut *driver, watch, output, target)
                        .map(Active::Watch)
                }
                read::raw::Kind::Metadata | read::raw::Kind::Stat => {
                    let mut scratch = Scratch::acquire(free)?;
                    match submit.try_metadata(
                        &mut *driver,
                        (*input).metadata.as_fd(),
                        &mut scratch.output,
                        target,
                    ) {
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
