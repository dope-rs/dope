use std::{cell, marker, mem, num::NonZero, ptr, vec};

use dope_sys::thread;
use o3::alloc::{self, VecExt};

use crate::Errno;

union Value<T, O> {
    task: mem::ManuallyDrop<T>,
    output: mem::ManuallyDrop<O>,
}

/// A single owned input transferred into a worker and returned as an output.
pub trait Task: Send {
    type Output: Send;
    fn run(self) -> Self::Output;
}

impl<F: FnOnce() -> O + Send, O: Send> Task for F {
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
            slots: Vec::try_new(capacity)?,
        })
    }
    pub fn try_push(&mut self, task: T, parent: P) -> Result<(), alloc::Error> {
        alloc::VecExt::try_vacant(&mut self.slots)?.insert(Slot {
            value: cell::UnsafeCell::new(Value {
                task: mem::ManuallyDrop::new(task),
            }),
            thread: cell::Cell::new(mem::MaybeUninit::uninit()),
            parent,
        });
        Ok(())
    }
    /// Retains every started worker even if the borrowing view is forgotten.
    ///
    pub fn scope<R>(mut self, run: impl for<'scope> FnOnce(Workers<'scope, T, O, P>) -> R) -> R {
        let mut group = Group {
            slots: mem::take(&mut self.slots),
            started: 0,
        };
        let result = run(Workers {
            group: &mut group,
            owner: marker::PhantomData,
        });
        group.take();
        result
    }
}

impl<T, O, P> Drop for Builder<T, O, P> {
    fn drop(&mut self) {
        for mut slot in self.slots.drain(..) {
            // SAFETY: only scope can start workers, after consuming these slots.
            // Every retained slot still owns its unstarted task.
            unsafe { mem::ManuallyDrop::drop(&mut slot.value.get_mut().task) };
        }
    }
}

/// A worker's parent-only metadata and private transfer storage.
pub struct Slot<T, O, P> {
    value: cell::UnsafeCell<Value<T, O>>,
    thread: cell::Cell<mem::MaybeUninit<thread::Handle>>,
    parent: P,
}

impl<T, O, P> Slot<T, O, P> {
    pub fn parent(&self) -> &P {
        &self.parent
    }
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
    /// Native entries retain exclusive access to their task and output cells.
    pub fn parents_mut(&mut self) -> impl ExactSizeIterator<Item = &mut P> {
        self.group.parents_mut()
    }
    /// Joins every started worker and hands back their outputs.
    ///
    /// The group retains no started slot afterwards, so its own join pass is empty.
    pub fn finish(self) -> Finished<T, O, P> {
        self.group.take()
    }
}

/// Joined outputs, in the original registration order.
pub struct Finished<T, O, P> {
    slots: vec::IntoIter<Slot<T, O, P>>,
}

impl<T, O, P> Workers<'_, T, O, P> {
    /// Spawns the remaining workers. The outer group owns every slot through
    /// each join, so the context pointer stays valid until its handle joins.
    /// A failure borrows the exact unstarted worker's parent metadata.
    pub fn start(&mut self, stack: NonZero<usize>) -> Result<(), (&P, Error)>
    where
        T: Task<Output = O>,
    {
        // SAFETY: only successful spawns extend started within this fixed
        // allocation; Workers cannot grow or remove slots before finish.
        let pending = unsafe { self.group.slots.get_unchecked(self.group.started..) };
        let Some(first) = pending.first() else {
            return Ok(());
        };
        let attr = thread::Attrs::with_stack(stack)
            .map_err(|error| (&first.parent, Error::Attributes(error)))?;
        for slot in pending {
            // SAFETY: Group owns this fixed slot allocation for the entire
            // scope. The callback alone accesses task/output until join; the
            // parent only accesses the disjoint handle and metadata. Store the
            // handle before any fallible step. Group joins every stored handle
            // before freeing slots, including when Workers is forgotten.
            let entry =
                unsafe { thread::raw::Entry::new(ptr::NonNull::new_unchecked(slot.value.get())) };
            let handle = entry
                .spawn(&attr)
                .map_err(|error| (&slot.parent, Error::Create(error)))?;
            slot.thread.set(mem::MaybeUninit::new(handle));
            self.group.started += 1;
        }
        Ok(())
    }
}

impl<T, O, P> Iterator for Finished<T, O, P> {
    type Item = (P, O);

    /// Yields each started worker's output; a started worker stores exactly one
    /// output before its handle joins, so every retained slot below has one.
    fn next(&mut self) -> Option<Self::Item> {
        let slot = self.slots.next()?;
        let Slot { value, parent, .. } = slot;
        // SAFETY: the group joined this worker, and the worker stores exactly one
        // output before returning, so the cell holds an initialized value.
        Some((
            parent,
            mem::ManuallyDrop::into_inner(unsafe { value.into_inner().output }),
        ))
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.slots.size_hint()
    }
}
impl<T, O, P> ExactSizeIterator for Finished<T, O, P> {}

impl<T, O, P> Drop for Finished<T, O, P> {
    fn drop(&mut self) {
        for slot in self.slots.as_mut_slice() {
            // SAFETY: the group joins every retained slot, and next removes
            // each yielded slot. Every remaining output is initialized and owned.
            unsafe { mem::ManuallyDrop::drop(&mut slot.value.get_mut().output) };
        }
    }
}

struct Group<T, O, P> {
    slots: Vec<Slot<T, O, P>>,
    /// Successful spawn prefix; this owner retains every remaining input.
    started: usize,
}

impl<T, O, P> Group<T, O, P> {
    fn parents_mut(&mut self) -> impl ExactSizeIterator<Item = &mut P> {
        let slots = self.slots.as_mut_ptr();
        (0..self.started).map(move |index| {
            // SAFETY: the started prefix lies within this fixed allocation.
            // Native entries access only task/output cells; this projection
            // lends only disjoint coordinator metadata for the Group borrow.
            unsafe {
                let slot = slots.add(index);
                &mut *ptr::addr_of_mut!((*slot).parent)
            }
        })
    }

    /// Joins every worker, drops unstarted inputs, and transfers the output prefix.
    fn take(&mut self) -> Finished<T, O, P> {
        // SAFETY: successful spawns alone extend started within this fixed
        // allocation; Workers cannot grow or remove slots before this take.
        for slot in unsafe { self.slots.get_unchecked(..self.started) } {
            // SAFETY: start stores each handle before extending this prefix.
            // This take consumes each handle and then clears the prefix before
            // any later drop; Handle retains thread confinement.
            let handle = unsafe {
                slot.thread
                    .replace(mem::MaybeUninit::uninit())
                    .assume_init()
            };
            handle.join();
        }
        let len = self.slots.len();
        let slots = self.slots.as_mut_ptr();
        // SAFETY: started fits this fixed allocation. The detached suffix
        // stays initialized and exclusively owned here until consumed below.
        unsafe { self.slots.set_len(self.started) };
        for index in self.started..len {
            // SAFETY: each suffix task and parent remains initialized here.
            // Consume both in original order without moving their storage.
            unsafe {
                let slot = slots.add(index);
                mem::ManuallyDrop::drop(&mut (*slot).value.get_mut().task);
                ptr::drop_in_place(ptr::addr_of_mut!((*slot).parent));
            }
        }
        self.started = 0;
        Finished {
            slots: mem::take(&mut self.slots).into_iter(),
        }
    }
}

// SAFETY: the enclosing native owner retains this exact transfer cell until
// its handle joins; task and output are accessed only by that native entry.
unsafe impl<T: Task<Output = O>, O> thread::raw::Task for Value<T, O> {
    unsafe fn run(context: ptr::NonNull<Self>) {
        // SAFETY: successful spawn transfers the initialized input once.
        let value = context.as_ptr();
        let task = unsafe { mem::ManuallyDrop::take(&mut (*value).task) };
        let output = task.run();
        // SAFETY: native join publishes this initialized output to its owner.
        unsafe { (*value).output = mem::ManuallyDrop::new(output) };
    }
}

/// A single started worker borrowed from its enclosing native owner.
pub struct Join<'scope, O> {
    worker: &'scope mut Option<Worker<O>>,
}

struct Worker<O> {
    thread: mem::ManuallyDrop<thread::Handle>,
    output: ptr::NonNull<O>,
}

impl<O> Join<'_, O> {
    /// Runs with one worker retained until native joining, even if Join is forgotten.
    pub fn scope<T: Task<Output = O>, R>(
        task: T,
        stack: NonZero<usize>,
        run: impl for<'scope> FnOnce(Join<'scope, O>) -> R,
    ) -> Result<R, Error> {
        let attrs = match thread::Attrs::with_stack(stack) {
            Ok(attrs) => attrs,
            Err(error) => {
                drop(run);
                drop(task);
                return Err(Error::Attributes(error));
            }
        };
        let value = cell::UnsafeCell::new(Value {
            task: mem::ManuallyDrop::new(task),
        });
        // SAFETY: value stays at this address until the enclosing Worker joins.
        // No reference to the live task/output field is exposed to the parent.
        let entry = unsafe { thread::raw::Entry::new(ptr::NonNull::new_unchecked(value.get())) };
        let handle = match entry.spawn(&attrs) {
            Ok(handle) => handle,
            Err(error) => {
                drop(attrs);
                drop(run);
                // SAFETY: rejected spawn did not transfer or run this input.
                unsafe { mem::ManuallyDrop::drop(&mut (*value.get()).task) };
                return Err(Error::Create(error));
            }
        };
        drop(attrs);
        // SAFETY: this is the exact union output field. The pointer is retained
        // without dereferencing it until the corresponding native handle joins.
        let output =
            unsafe { ptr::NonNull::new_unchecked(ptr::addr_of_mut!((*value.get()).output).cast()) };
        let mut worker = Some(Worker {
            thread: mem::ManuallyDrop::new(handle),
            output,
        });
        Ok(run(Join {
            worker: &mut worker,
        }))
    }

    pub fn finish(self) -> O {
        // SAFETY: scope constructs one Join immediately from Some(Worker).
        // No other access can consume it during this exclusive loan; finish
        // consumes the sole Join and clears its enclosing owner before effects.
        let worker = unsafe {
            let worker = self.worker.as_mut_slice().as_mut_ptr().read();
            ptr::write(self.worker, None);
            worker
        };
        worker.finish()
    }
}

impl<O> Worker<O> {
    fn finish(self) -> O {
        let mut this = mem::ManuallyDrop::new(self);
        // SAFETY: this owner consumes its handle once. Native join completes
        // before reading the one initialized output at the retained address.
        unsafe {
            mem::ManuallyDrop::drop(&mut this.thread);
            this.output.as_ptr().read()
        }
    }
}

impl<O> Drop for Worker<O> {
    fn drop(&mut self) {
        // SAFETY: only a still-owned Worker reaches this destructor. Join first;
        // then consume its unread output before the lexical value backing ends.
        unsafe {
            mem::ManuallyDrop::drop(&mut self.thread);
            ptr::drop_in_place(self.output.as_ptr());
        }
    }
}
