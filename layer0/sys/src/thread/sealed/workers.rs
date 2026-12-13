use std::{
    cell::{self, UnsafeCell},
    marker,
    mem::{ManuallyDrop, MaybeUninit, take},
    num::NonZero,
    ptr, vec,
};

use o3::{
    alloc,
    base::marker::ThreadBound,
    mem::{self, slot},
};

use crate::{Errno, kernel};

/// A single owned input transferred into a worker and returned as an output.
pub trait Entry: Send {
    type Output: Send;
    fn run(self) -> Self::Output;
}

impl<F: FnOnce() -> O + Send, O: Send> Entry for F {
    type Output = O;

    fn run(self) -> O {
        self()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Attributes(Errno),
    Create(Errno),
}

/// Builds the one allocation retained for the complete worker scope.
pub struct Builder<T, O, P> {
    slots: Vec<Slot<T, O, P>>,
}

impl<T, O, P> Builder<T, O, P> {
    pub fn try_new(capacity: usize) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: alloc::Global.try_vec(capacity)?,
        })
    }

    pub fn try_push(&mut self, entry: T, parent: P) -> Result<(), alloc::Error> {
        alloc::raw::Vacant::try_one::<true>(&mut self.slots)?.insert(Slot(Record {
            value: prepare(entry),
            thread: cell::Cell::new(MaybeUninit::uninit()),
            parent,
        }));
        Ok(())
    }

    /// Retains every started worker even if the borrowing view is forgotten.
    pub fn scope<R>(self, run: impl for<'scope> FnOnce(Workers<'scope, T, O, P>) -> R) -> R {
        let mut group = Group {
            slots: ManuallyDrop::new(self.slots),
            started: 0,
        };
        let result = run(Workers {
            group: &mut group,
            owner: marker::PhantomData,
        });
        group.finish();
        result
    }
}

/// A worker's parent-only metadata and private transfer storage.
#[repr(transparent)]
pub struct Slot<T, O, P>(Record<T, O, P>);

struct Record<T, O, P> {
    value: Value<T, O>,
    thread: cell::Cell<MaybeUninit<Handle>>,
    parent: P,
}

impl<T, O, P> Slot<T, O, P> {
    pub fn parent(&self) -> &P {
        &self.0.parent
    }
}

struct Group<T, O, P> {
    slots: ManuallyDrop<Vec<Slot<T, O, P>>>,
    started: usize,
}

/// Borrowing authority to start and observe the scope-owned workers.
pub struct Workers<'scope, T, O, P> {
    group: &'scope mut Group<T, O, P>,
    owner: marker::PhantomData<fn(&'scope ()) -> &'scope ()>,
}

impl<T, O, P> Workers<'_, T, O, P> {
    pub fn entries(&self) -> &[Slot<T, O, P>] {
        &self.group.slots
    }

    /// Mutably borrows only coordinator metadata for the started worker prefix.
    pub fn parents_mut(&mut self) -> impl ExactSizeIterator<Item = &mut P> {
        let group = &mut *self.group;
        let slots = group.slots.as_mut_ptr();
        (0..group.started).map(move |index| {
            // SAFETY: distinct prefix indices point into fixed storage. Borrow only
            // the parent; the live native worker accesses the disjoint transfer cell.
            unsafe { &mut (*slots.add(index)).0.parent }
        })
    }

    /// Spawns the remaining workers or borrows the first failed worker's parent.
    pub fn start(&mut self, stack: NonZero<usize>) -> Result<(), (&P, Error)>
    where
        T: Entry<Output = O>,
    {
        let group = &mut *self.group;
        let mut pending = group.slots.iter().skip(group.started).peekable();
        let Some(&first) = pending.peek() else {
            return Ok(());
        };
        let mut storage = MaybeUninit::uninit();
        let attr = Attrs::with_stack(&mut storage, stack)
            .map_err(|error| (first.parent(), Error::Attributes(error)))?;
        for slot in pending {
            let handle = attr
                .spawn(&slot.0.value)
                .map_err(|error| (slot.parent(), Error::Create(error)))?;
            slot.0.thread.set(MaybeUninit::new(handle));
            group.started += 1;
        }
        Ok(())
    }

    pub fn finish(self) -> Finished<T, O, P> {
        self.group.finish()
    }
}

/// Joined outputs, in the original registration order.
pub struct Finished<T, O, P> {
    slots: vec::IntoIter<Record<T, O, P>>,
}

impl<T, O, P> Iterator for Finished<T, O, P> {
    type Item = (P, O);

    fn next(&mut self) -> Option<Self::Item> {
        let Record { value, parent, .. } = self.slots.next()?;
        let output = unsafe { slot::raw::Guard::occupied(value.get().cast::<O>()) };
        Some((parent, output.into_inner()))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.slots.size_hint()
    }
}

impl<T, O, P> ExactSizeIterator for Finished<T, O, P> {}

impl<T, O, P> Drop for Finished<T, O, P> {
    fn drop(&mut self) {
        for slot in self.slots.as_mut_slice() {
            unsafe { slot.value.get().cast::<O>().drop_in_place() };
        }
    }
}

/// A single started worker borrowed from its enclosing native owner.
pub struct Join<'scope, O> {
    worker: slot::Occupied<'scope, (Handle, ptr::NonNull<O>), (), slot::Tagged>,
}

impl<'scope, O> Join<'scope, O> {
    pub fn shorten<'p>(self) -> Join<'p, O>
    where
        'scope: 'p,
    {
        Join {
            worker: self.worker,
        }
    }

    /// Runs with one worker retained until native joining, even if Join is forgotten.
    pub fn scope<T: Entry<Output = O>, R>(
        entry: T,
        stack: NonZero<usize>,
        run: impl for<'a> FnOnce(Join<'a, O>) -> R,
    ) -> Result<R, Error> {
        let value = prepare(entry);
        let mut storage = MaybeUninit::uninit();
        let handle = match Attrs::with_stack(&mut storage, stack)
            .map_err(Error::Attributes)
            .and_then(|attrs| attrs.spawn(&value).map_err(Error::Create))
        {
            Ok(handle) => handle,
            Err(error) => {
                drop(run);
                unsafe { value.get().cast::<T>().drop_in_place() };
                return Err(error);
            }
        };
        let mut worker = mem::raw::Storage::new(());
        let result = run(Join {
            worker: worker.insert((handle, ptr::NonNull::from(&value).cast())),
        });
        if let Some(worker) = worker.occupied() {
            drop(Join { worker }.reap());
        }
        Ok(result)
    }

    pub fn finish(self) -> O {
        self.reap().into_inner()
    }

    fn reap(self) -> slot::Occupied<'scope, O> {
        let ((handle, output), _) = self.worker.take();
        drop(handle);
        unsafe { slot::raw::Guard::occupied(output.as_ptr()) }
    }
}

impl<T, O, P> Drop for Slot<T, O, P> {
    fn drop(&mut self) {
        unsafe { self.0.value.get().cast::<T>().drop_in_place() };
    }
}

impl<T, O, P> Group<T, O, P> {
    fn finish(&mut self) -> Finished<T, O, P> {
        let mut slots = take(&mut self.slots);
        let started = take(&mut self.started);
        for slot in slots.iter().take(started) {
            drop(unsafe { (*slot.0.thread.as_ptr()).assume_init_read() });
        }
        slots.truncate(started);
        let (base, len, cap) = ManuallyDrop::into_inner(slots).into_raw_parts();
        let joined = unsafe { Vec::from_raw_parts(base.cast(), len, cap) };
        Finished {
            slots: joined.into_iter(),
        }
    }
}

type Value<T, O> = UnsafeCell<MaybeUninit<slot::Fork<T, O>>>;

fn prepare<T, O>(entry: T) -> Value<T, O> {
    let mut value = MaybeUninit::uninit();
    slot::Vacant::new(&mut value)
        .after::<(), T>()
        .insert(entry)
        .detach();
    UnsafeCell::new(value)
}

/// Native thread attributes carrying one validated stack extent.
#[repr(transparent)]
struct Attrs(libc::pthread_attr_t);

impl Attrs {
    /// Initializes attributes for a thread with the exact requested stack.
    fn with_stack(
        storage: &mut MaybeUninit<Self>,
        stack: NonZero<usize>,
    ) -> Result<slot::Occupied<'_, Self>, Errno> {
        let mut raw = slot::Vacant::new(storage);
        unsafe {
            kernel::raw::Status::new(libc::pthread_attr_init(raw.as_mut_ptr().cast()))
                .try_direct()?;
            let mut attr = slot::raw::Guard::assume_init(raw);
            kernel::raw::Status::new(libc::pthread_attr_setstacksize(
                &mut attr.get_mut().0,
                stack.get(),
            ))
            .try_direct()?;
            Ok(attr)
        }
    }

    fn spawn<T: Entry>(&self, value: &Value<T, T::Output>) -> Result<Handle, Errno> {
        let mut thread = MaybeUninit::uninit();
        unsafe {
            kernel::raw::Status::new(libc::pthread_create(
                thread.as_mut_ptr(),
                &self.0,
                run::<T>,
                value.get().cast(),
            ))
            .try_direct()?;
            Ok(Handle(thread.assume_init(), ThreadBound::NEW))
        }
    }
}

/// Destroys the uniquely owned attributes; no caller can invalidate them first.
impl Drop for Attrs {
    fn drop(&mut self) {
        // SAFETY: these initialized attributes are exclusively owned and destroyed
        // once. Only stack size was changed, so no work-interval port is retained;
        // destruction returns exactly zero on the admitted native implementations.
        unsafe { libc::pthread_attr_destroy(&mut self.0) };
    }
}

/// One joinable native thread, joined on drop by its creating thread.
#[repr(transparent)]
struct Handle(libc::pthread_t, ThreadBound);

impl Drop for Handle {
    fn drop(&mut self) {
        // SAFETY: successful spawn created this unique joinable handle, retained
        // by its creating thread. pthread_join returns zero or a positive error
        // code, which is checked before the owner can reclaim worker storage.
        if let Err(cause) = unsafe {
            kernel::raw::Status::new(libc::pthread_join(self.0, ptr::null_mut())).try_direct()
        } {
            kernel::Fatal::Join(cause).terminate()
        }
    }
}

extern "C" fn run<T: Entry>(context: *mut std::ffi::c_void) -> *mut std::ffi::c_void {
    unsafe {
        let input = context.cast::<T>().read();
        context.cast::<T::Output>().write(input.run());
    }
    ptr::null_mut()
}
