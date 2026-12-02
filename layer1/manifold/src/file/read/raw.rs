use std::{cell, mem, ops, os::fd::AsFd as _, pin};

use dope_core::{
    control,
    driver::{
        self, life,
        retained::flight,
        route::{self, Identity, indices},
        schedule::{self, ready::wake},
        settings,
    },
    executor,
    io::{self, fs, transfer},
};
use o3::{
    alloc,
    buffer::{bytes::bounded, raw::Target},
    mem::{Lease, Rejected, Return, lease::Open},
};

use crate::file::read::{
    self, Active, Batch, Error, FREE, Metadata, MetadataError, Phase, Poll, Reader, Reply, Request,
    Slot, Ticket,
};

pub struct Read<R: Return, F, O> {
    file: F,
    output: Lease<R, Open>,
    offset: O,
    length: transfer::NonZero,
}

pub(super) struct Scratch {
    output: fs::metadata::Output,
    pub(super) next: Option<Box<Self>>,
}

impl Scratch {
    fn acquire(free: &mut Option<Box<Self>>) -> Result<Box<Self>, Error> {
        match free.take() {
            Some(mut scratch) => {
                *free = scratch.next.take();
                Ok(scratch)
            }
            None => alloc::BoxExt::try_new(Self {
                output: fs::metadata::Output::UNINIT,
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

impl<R: Return<Item: Target>> read::Read<R> {
    /// Reuses the admitted allocation without filling or copying it.
    pub fn at(mut self, offset: fs::Offset) -> Self {
        self.offset = offset;
        self
    }

    pub const fn offset(&self) -> fs::Offset {
        self.offset
    }

    /// Selects the remaining allocation without copying its initialized prefix.
    pub fn try_append_at(
        mut self,
        offset: fs::Offset,
    ) -> Result<Self, Rejected<Self, read::SizeError>> {
        let remaining = self.output.item().capacity() - self.output.item().as_ref().len();
        // SAFETY: the private owner retains try_new's admitted capacity and prefix.
        let remaining =
            transfer::Len::from(unsafe { o3::base::num::bounded::raw::U32::from_proven(remaining as u32) });
        let Some(length) = remaining.nonzero() else {
            return Err(Rejected::new(self, read::SizeError::Empty));
        };
        self.length = length;
        self.offset = offset;
        Ok(self)
    }
}

impl<'d> read::Read<read::Release<read::Buffer<'d>>> {
    pub fn try_allocate(
        file: fs::File,
        budget: &o3::buffer::resident::Budget<'d>,
        length: transfer::NonZero,
        offset: fs::Offset,
    ) -> Result<Self, o3::buffer::storage::AllocError<o3::mem::credit::Error>> {
        let output = o3::buffer::storage::Owned::try_allocate(budget, length.widen().get())?;
        Ok(Self {
            file,
            output: Lease::open(read::Release::default(), output),
            offset,
            length,
        })
    }
}

impl<R: Return<Item: Target>, F, O> Read<R, F, O> {
    pub fn try_new(
        file: F,
        output: Lease<R, Open>,
        offset: O,
    ) -> Result<Self, Rejected<(F, Lease<R, Open>, O), read::SizeError>> {
        let length = transfer::Len::try_new(output.item().capacity())
            .map_err(read::SizeError::Overflow)
            .and_then(|length| length.nonzero().ok_or(read::SizeError::Empty));
        let length = match length {
            Ok(length) => length,
            Err(cause) => return Err(Rejected::new((file, output, offset), cause)),
        };
        Ok(Self {
            file,
            output,
            offset,
            length,
        })
    }

    pub fn into_parts(self) -> (F, Lease<R, Open>, O) {
        (self.file, self.output, self.offset)
    }

    pub(super) fn prepare(&mut self) {
        let prefix = self.output.item().capacity() - self.length.widen().get();
        self.output.item_mut().truncate(prefix);
    }

    pub fn output(&self) -> bounded::Value<&[u8]> {
        // SAFETY: the private owner retains its admitted capacity, and initialized
        // length cannot exceed it. This borrow prevents resubmission or mutation.
        bounded::Value::from_raw(unsafe { bounded::raw::Input::new(self.output.item().as_ref()) })
    }

    fn borrow(&mut self) -> (&F, bounded::Value<&mut [mem::MaybeUninit<u8>]>, &O) {
        let output = self.output.item_mut();
        // SAFETY: admission retains this positive suffix through native access;
        // the read operation only initializes bytes and cannot change the backing.
        let output = bounded::Value::from_raw(unsafe { bounded::raw::Input::new(output.spare()) });
        (&self.file, output, &self.offset)
    }

    fn complete(&mut self, amount: transfer::NonZero) {
        let output = self.output.item_mut();
        // SAFETY: the matching terminal CQ ended native access and initialized
        // this suffix within the exact admitted window.
        unsafe { output.complete(amount.widen().get()) };
    }
}

impl<R: Return<Item: Target>> read::Batch<R> {
    pub fn events(&self) -> fs::watch::raw::Events<'_> {
        // SAFETY: private successful watch completion follows the matching terminal
        // CQ. Watch preparation discards any prior prefix; errors never yield Batch.
        unsafe { fs::watch::raw::events(&self.0.file, self.0.output().into_inner()) }
    }

    pub fn into_read(self) -> read::Watch<R> {
        self.0
    }
}

pub(super) use operation::Input;
use operation::Kind;

union Inputs<R: Return> {
    open: mem::ManuallyDrop<fs::OpenRequest>,
    directory: mem::ManuallyDrop<fs::OpenRequest<fs::Dir>>,
    read: mem::ManuallyDrop<read::Read<R>>,
    watch: mem::ManuallyDrop<read::Watch<R>>,
    metadata: mem::ManuallyDrop<Metadata>,
}

union Results {
    open: mem::ManuallyDrop<Result<fs::File, Error>>,
    read: mem::ManuallyDrop<Result<transfer::Len, Error>>,
    metadata: mem::ManuallyDrop<Result<fs::metadata::Value, MetadataError>>,
}

pub(super) struct Entry<'d, R: Return> {
    index: cell::UnsafeCell<mem::MaybeUninit<indices::SlotIndex>>,
    pub(super) phase: cell::Cell<Phase<'d>>,
    pub(super) waiter: cell::Cell<Option<wake::Waker<'d>>>,
    pub(super) reply: cell::Cell<Reply>,
    kind: cell::Cell<Kind>,
    input: cell::UnsafeCell<mem::MaybeUninit<Inputs<R>>>,
    result: cell::UnsafeCell<mem::MaybeUninit<Results>>,
}

impl<'d, R: Return> Default for Entry<'d, R> {
    fn default() -> Self {
        Self {
            index: cell::UnsafeCell::new(mem::MaybeUninit::uninit()),
            phase: cell::Cell::new(Phase::Queued),
            waiter: cell::Cell::new(None),
            reply: cell::Cell::new(Reply::Detached),
            kind: cell::Cell::new(Kind::Open),
            input: cell::UnsafeCell::new(mem::MaybeUninit::uninit()),
            result: cell::UnsafeCell::new(mem::MaybeUninit::uninit()),
        }
    }
}

impl<'d, R: Return> Entry<'d, R> {
    pub(super) fn initialize(&self, index: indices::SlotIndex) {
        // SAFETY: Port builds these same counted slots before exposing any ticket.
        unsafe { (*self.index.get()).write(index) };
    }

    pub(super) fn insert<O: Request<R>>(&self, request: O) {
        // SAFETY: the sealed request is one of Inputs' exact members. All union
        // members start at offset zero; FREE owns this vacant, aligned storage.
        unsafe { (*self.input.get()).as_mut_ptr().cast::<O>().write(request) };
        self.kind.set(O::KIND);
    }

    pub(super) fn fail(&self, cause: Error) {
        let result = match self.kind.get() {
            Kind::Open | Kind::Directory => Results {
                open: mem::ManuallyDrop::new(Err(cause)),
            },
            Kind::Read | Kind::Watch => Results {
                read: mem::ManuallyDrop::new(Err(cause)),
            },
            Kind::Metadata => Results {
                metadata: mem::ManuallyDrop::new(Err(MetadataError::Operation(cause))),
            },
        };
        // SAFETY: this unsubmitted or native-quiescent operation has no prior result.
        unsafe { (*self.result.get()).write(result) };
    }
}

mod operation {
    use super::*;

    #[derive(Clone, Copy)]
    pub enum Kind {
        Open,
        Directory,
        Read,
        Watch,
        Metadata,
    }

    pub trait Input<R: Return>: Sized {
        type Result;
        const KIND: Kind;
        fn prepare(&mut self)
        where
            R::Item: Target,
        {
        }
        /// # Safety
        /// The result is the terminal reply of this exact submitted request.
        unsafe fn complete(self, result: Self::Result) -> <Self as Request<R>>::Output
        where
            Self: Request<R>;
    }
}

impl<R: Return> Request<R> for fs::OpenRequest {
    type Output = (Self, Result<fs::File, Error>);
}

impl<R: Return> operation::Input<R> for fs::OpenRequest {
    type Result = Result<fs::File, Error>;
    const KIND: Kind = Kind::Open;

    unsafe fn complete(self, result: Self::Result) -> <Self as Request<R>>::Output {
        (self, result)
    }
}

impl<R: Return> Request<R> for fs::OpenRequest<fs::Dir> {
    type Output = (fs::path::Confined, Result<fs::Dir, Error>);
}

impl<R: Return> operation::Input<R> for fs::OpenRequest<fs::Dir> {
    type Result = Result<fs::File, Error>;
    const KIND: Kind = Kind::Directory;

    unsafe fn complete(self, result: Self::Result) -> <Self as Request<R>>::Output {
        let result = match result {
            Ok(file) => {
                // SAFETY: this exact typed directory request owns the matching opened FD.
                unsafe { self.try_complete(file) }.map_err(Error::Allocation)
            }
            Err(cause) => Err(cause),
        };
        (self.into_path(), result)
    }
}

impl<R: Return> Request<R> for read::Read<R> {
    type Output = (Self, Result<transfer::Len, Error>);
}

impl<R: Return> operation::Input<R> for read::Read<R> {
    type Result = Result<transfer::Len, Error>;
    const KIND: Kind = Kind::Read;

    fn prepare(&mut self)
    where
        R::Item: Target,
    {
        Read::prepare(self);
    }

    unsafe fn complete(self, result: Self::Result) -> <Self as Request<R>>::Output {
        (self, result)
    }
}

impl<R: Return> Request<R> for read::Watch<R> {
    type Output = Result<Batch<R>, Rejected<Self, Error>>;
}

impl<R: Return> operation::Input<R> for read::Watch<R> {
    type Result = Result<transfer::Len, Error>;
    const KIND: Kind = Kind::Watch;

    fn prepare(&mut self)
    where
        R::Item: Target,
    {
        Read::prepare(self);
    }

    unsafe fn complete(self, result: Self::Result) -> <Self as Request<R>>::Output {
        match result {
            Ok(_) => Ok(Batch(self)),
            Err(cause) => Err(Rejected::new(self, cause)),
        }
    }
}

impl<R: Return> Request<R> for Metadata {
    type Output = (fs::File, Result<fs::metadata::Value, MetadataError>);
}

impl<R: Return> operation::Input<R> for Metadata {
    type Result = Result<fs::metadata::Value, MetadataError>;
    const KIND: Kind = Kind::Metadata;

    unsafe fn complete(self, result: Self::Result) -> <Self as Request<R>>::Output {
        (self.0, result)
    }
}

impl<'p, 'd, O: Request<R>, R: Return> Ticket<'p, 'd, O, R> {
    pub fn poll(self, waiter: Option<wake::Waker<'d>>) -> Poll<'p, 'd, O, R> {
        self.observe::<false>(waiter)
    }

    pub fn cancel(self, waiter: Option<wake::Waker<'d>>) -> Poll<'p, 'd, O, R> {
        self.observe::<true>(waiter)
    }

    fn observe<const CANCEL: bool>(self, waiter: Option<wake::Waker<'d>>) -> Poll<'p, 'd, O, R> {
        if self.pending::<CANCEL>(waiter) {
            Poll::Pending(self)
        } else {
            // SAFETY: this same ticket observed terminal completion; no driver call intervenes.
            Poll::Ready(unsafe { self.complete() })
        }
    }

    fn pending<const CANCEL: bool>(&self, waiter: Option<wake::Waker<'d>>) -> bool {
        let entry = self.slot.state();
        // SAFETY: this thread-bound slot cannot mutate during this discriminant-only borrow.
        if matches!(unsafe { &*entry.phase.as_ptr() }, Phase::Done) {
            return false;
        }
        if CANCEL && entry.reply.replace(Reply::Cancelling) == Reply::Waiting {
            self.slot.push::<{ read::WORK }>(());
        }
        entry.waiter.set(waiter);
        true
    }

    /// # Safety
    /// This exact ticket just observed Done without an intervening driver call.
    unsafe fn complete(self) -> O::Output {
        let entry = self.slot.state();
        // SAFETY: the original terminal completion initialized this O's result
        // and ended native access; this ticket is its sole consuming owner.
        let (request, result) = unsafe {
            (
                (*entry.input.get()).as_ptr().cast::<O>().read(),
                (*entry.result.get()).as_ptr().cast::<O::Result>().read(),
            )
        };
        self.slot.push::<FREE>(());
        mem::forget(self);
        unsafe { request.complete(result) }
    }
}

impl<'d, O: Request<R>, R: Return<Item: Target>> executor::task::Fiber<'d>
    for read::Operation<'_, 'd, O, R>
{
    type Output = Result<O::Output, Rejected<O, read::Admission>>;

    fn poll(call: executor::task::PollCall<'_, '_, 'd, Self>) -> std::task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        if let read::Stage::Ticket(ticket) = &this.stage {
            if ticket.pending::<false>(Some(context.completion())) {
                return std::task::Poll::Pending;
            }
        }
        match mem::replace(&mut this.stage, read::Stage::Done) {
            read::Stage::Request { port, request } => match port.try_request(request) {
                Ok(ticket) => {
                    ticket.slot.state().waiter.set(Some(context.completion()));
                    this.stage = read::Stage::Ticket(ticket);
                    std::task::Poll::Pending
                }
                Err(cause) => std::task::Poll::Ready(Err(cause)),
            },
            read::Stage::Ticket(ticket) => {
                // SAFETY: this same ticket observed Done above; consuming its
                // containing stage neither reenters the driver nor exposes it.
                std::task::Poll::Ready(Ok(unsafe { ticket.complete() }))
            }
            read::Stage::Done => std::task::Poll::Pending,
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
    if NATURAL {
        // Original Entry field destruction: terminal result precedes input.
        drop(result);
        drop(input);
    } else {
        // Explicit completion frees its slot before reentrant input/result Drop.
        drop((input, result));
    }
}

pub(super) fn discard<const NATURAL: bool, R: Return>(slot: &Slot<'_, '_, R>, done: bool) {
    // SAFETY: the private owning caller removed this operation's phase; Kind
    // and its typed payload were published together in the same fixed slot.
    unsafe {
        match slot.state().kind.get() {
            Kind::Open => release::<NATURAL, fs::OpenRequest, R>(slot, done),
            Kind::Directory => release::<NATURAL, fs::OpenRequest<fs::Dir>, R>(slot, done),
            Kind::Read => release::<NATURAL, read::Read<R>, R>(slot, done),
            Kind::Watch => release::<NATURAL, read::Watch<R>, R>(slot, done),
            Kind::Metadata => release::<NATURAL, Metadata, R>(slot, done),
        }
    }
}

pub(super) fn submit<'d, ID: Identity, R: Return<Item: Target>>(
    entry: &Entry<'d, R>,
    slots: &flight::Slots<'d, ID>,
    free: &mut Option<Box<Scratch>>,
    driver: &mut driver::Local<'d>,
) -> Result<Active<'d>, Error> {
    // SAFETY: Port initialized every index before exposing this fixed storage.
    let index = unsafe { (*entry.index.get()).assume_init_read() };
    let target = driver
        .driver_ref()
        .targets::<ID>()
        .bind(index, route::Epoch::INITIAL);
    // SAFETY: the caller owns the unsubmitted phase of this exact input.
    // Request and native options stay in this fixed slot until terminal completion.
    unsafe {
        let input = (*entry.input.get()).as_mut_ptr();
        match entry.kind.get() {
            Kind::Open => slots
                .try_file(&mut *driver, (*input).open.submission(target))
                .map(Active::Open)
                .map_err(Error::Submission),
            Kind::Directory => slots
                .try_file(&mut *driver, (*input).directory.submission(target))
                .map(Active::Open)
                .map_err(Error::Submission),
            Kind::Read => {
                let (file, output, offset) = (*(*input).read).borrow();
                let operation = fs::Submission::read_at(file.as_fd(), output, *offset, target);
                slots
                    .try_file(&mut *driver, operation)
                    .map(Active::Read)
                    .map_err(Error::Submission)
            }
            Kind::Watch => {
                let (watch, output, ()) = (*(*input).watch).borrow();
                let operation = fs::Submission::watch(watch, output, target);
                slots
                    .try_file(&mut *driver, operation)
                    .map(Active::Watch)
                    .map_err(Error::Submission)
            }
            Kind::Metadata => {
                let mut scratch = Scratch::acquire(free)?;
                let operation = fs::Submission::metadata(
                    (&(*input).metadata).0.as_fd(),
                    &mut scratch.output,
                    target,
                );
                match slots.try_file(&mut *driver, operation) {
                    Ok(flight) => Ok(Active::Metadata(flight, scratch)),
                    Err(cause) => {
                        Scratch::release(free, scratch);
                        Err(Error::Submission(cause))
                    }
                }
            }
        }
    }
}
impl<'d, ID: Identity, R: Return<Item: Target>> executor::raw::Layout<'d>
    for Reader<'_, 'd, ID, R>
{
    type Scope = std::marker::PhantomData<ID>;
    type ParkPlan = ();
}

// SAFETY: installation retains the port's fixed request slots and the flight
// group; neither cancellation nor shutdown releases submitted resources.
unsafe impl<'d, ID: Identity, R: Return<Item: Target>> executor::raw::App<'d>
    for Reader<'_, 'd, ID, R>
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const PARK: bool = true;

    fn install(app: pin::Pin<&mut Self>, _: life::Install<'_, 'd>) {
        app.port.accepting.set(true);
    }

    unsafe fn park<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        app.get_mut().advance(turn, driver);
    }

    fn shutdown(
        app: pin::Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        app.get_mut().close();
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ops::ControlFlow<()> {
        let this = app.get_ref();
        if !this.port.slots.queue::<{ read::WORK }>().is_empty() || this.closing.is_some() {
            return ops::ControlFlow::Break(());
        }
        if let Some(waits) = state
            && this.port.pending.get() != 0
        {
            waits.event(view.regions().0.proof());
        }
        ops::ControlFlow::Continue(())
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        _: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        let this = app.get_mut();
        this.port.accepting.set(false);
        this.closing = None;
        let port = this.port;
        for slot in port.slots.iter() {
            if slot.get::<FREE>().is_some() {
                continue;
            }
            match slot.state().phase.replace(Phase::Queued) {
                Phase::Queued => {
                    this.fail(&slot, Error::Shutdown);
                }
                Phase::Active { flight, .. } => {
                    flight.retire(&mut this.free);
                    this.fail(&slot, Error::Shutdown);
                }
                Phase::Done => slot.state().phase.set(Phase::Done),
            }
        }
    }

    fn dispatch<'event>(
        app: pin::Pin<&mut Self>,
        event: executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ops::ControlFlow<executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        use io::event::Selected;

        let this = app.get_mut();
        let port = this.port;
        match event.select() {
            Selected::Read(member) => {
                let Some(slot) = port
                    .slots
                    .get(member.get().token().slot().index().into_usize())
                else {
                    return ops::ControlFlow::Break(member.into_dispatch());
                };
                let entry = slot.state();
                match entry.phase.replace(Phase::Queued) {
                    Phase::Active {
                        flight: Active::Read(flight),
                        ..
                    } if flight.matches(member.get().token()) => {
                        let (done, _) = member.take();
                        drop(flight);
                        let result = done.outcome().map_err(Error::System);
                        // SAFETY: the exact Read flight owns this initialized
                        // member and its matching CQ ended native access.
                        unsafe {
                            if let Ok(amount) = result
                                && let Some(amount) = amount.nonzero()
                            {
                                Read::complete(
                                    &mut *(*(*entry.input.get()).as_mut_ptr()).read,
                                    amount,
                                );
                            }
                            (*entry.result.get()).write(Results {
                                read: mem::ManuallyDrop::new(result),
                            });
                        }
                        port.settle(&slot);
                    }
                    Phase::Active {
                        flight: Active::Watch(flight),
                        ..
                    } if flight.matches(member.get().token()) => {
                        let (done, _) = member.take();
                        drop(flight);
                        let result = done.outcome().map_err(Error::System);
                        // SAFETY: the exact Watch flight owns this initialized
                        // member and its matching CQ ended native access.
                        unsafe {
                            if let Ok(amount) = result
                                && let Some(amount) = amount.nonzero()
                            {
                                Read::complete(
                                    &mut *(*(*entry.input.get()).as_mut_ptr()).watch,
                                    amount,
                                );
                            }
                            (*entry.result.get()).write(Results {
                                read: mem::ManuallyDrop::new(result),
                            });
                        }
                        port.settle(&slot);
                    }
                    phase => {
                        entry.phase.set(phase);
                        return ops::ControlFlow::Break(member.into_dispatch());
                    }
                }
            }
            Selected::Open(member) => {
                let Some(slot) = port
                    .slots
                    .get(member.get().token().slot().index().into_usize())
                else {
                    return ops::ControlFlow::Break(member.into_dispatch());
                };
                let entry = slot.state();
                match entry.phase.replace(Phase::Queued) {
                    Phase::Active {
                        flight: Active::Open(flight),
                        ..
                    } if flight.matches(member.get().token()) => {
                        let (done, _) = member.take();
                        drop(flight);
                        let result = match done.into_parts().1 {
                            io::event::file::open::Outcome::Opened(fd) => Ok(fs::File::from(fd)),
                            io::event::file::open::Outcome::Failed(cause) => Err(cause),
                        };
                        // SAFETY: both exact Open request kinds use this result member.
                        unsafe {
                            (*entry.result.get()).write(Results {
                                open: mem::ManuallyDrop::new(result.map_err(Error::System)),
                            });
                        }
                        port.settle(&slot);
                    }
                    phase => {
                        entry.phase.set(phase);
                        return ops::ControlFlow::Break(member.into_dispatch());
                    }
                }
            }
            Selected::Sync(member) => {
                let Some(slot) = port
                    .slots
                    .get(member.get().token().slot().index().into_usize())
                else {
                    return ops::ControlFlow::Break(member.into_dispatch());
                };
                let entry = slot.state();
                match entry.phase.replace(Phase::Queued) {
                    Phase::Active {
                        flight: Active::Metadata(flight, scratch),
                        ..
                    } if flight.matches(member.get().token()) => {
                        let (done, _) = member.take();
                        drop(flight);
                        let result = match done.outcome() {
                            Ok(()) => {
                                // SAFETY: this matching CQ initialized the original scratch.
                                unsafe { scratch.output.try_result() }
                                    .map(|(kind, length, identity)| {
                                        (kind, fs::Len::from(length), identity)
                                    })
                                    .map_err(MetadataError::Value)
                            }
                            Err(cause) => Err(MetadataError::Operation(Error::System(cause))),
                        };
                        Scratch::release(&mut this.free, scratch);
                        // SAFETY: this result belongs to the admitted metadata input.
                        unsafe {
                            (*entry.result.get()).write(Results {
                                metadata: mem::ManuallyDrop::new(result),
                            });
                        }
                        port.settle(&slot);
                    }
                    phase => {
                        entry.phase.set(phase);
                        return ops::ControlFlow::Break(member.into_dispatch());
                    }
                }
            }
            other => return ops::ControlFlow::Break(other.into_dispatch()),
        }
        ops::ControlFlow::Continue(())
    }
}

// SAFETY: the view only borrows this installed owner's request port. Admission
// cannot access a submitted buffer or release its descriptor.
unsafe impl<'p, 'd, ID: Identity, R: Return<Item: Target>> control::Control<'d>
    for Reader<'p, 'd, ID, R>
{
    type View<'step>
        = &'p read::Port<'d, R>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(owner: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        owner.as_ref().get_ref().port
    }
}
