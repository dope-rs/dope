use crate::network::{
    conn::{self, setup, slot::types},
    listener, wire,
};
use dope_core::{
    dope_sys::io::reactor::event::{Connect, Entry, kind},
    driver::{
        self,
        retained::flight,
        route::{self, Identity},
    },
    io::{
        fd::handles,
        socket::{self, option, pending},
    },
};
use o3::mem::slot;
use std::{
    mem::{self, MaybeUninit},
    ptr,
};

pub(crate) fn tuned<'d>(
    state: &mut conn::Setup<'d>,
    done: &Entry<flight::Complete<'d>, kind::Tuning, Result<u32, dope_core::Errno>>,
    closing: bool,
) -> setup::Completion {
    let place = ptr::from_mut(state);
    // SAFETY: this exclusive place contains the live resident for the whole transition.
    unsafe {
        let setup::Setup::Tuning(owner) = &mut *place else {
            return setup::Completion::Stale;
        };
        complete(place.cast(), owner, done, closing)
    }
}

pub(crate) fn connected<'d>(
    state: &mut conn::Setup<'d>,
    done: &Entry<flight::Complete<'d>, kind::Connect, Result<(), Connect>>,
) -> setup::Completion<Connect> {
    let place = ptr::from_mut(state);
    // SAFETY: this exclusive place contains the live resident for the whole transition.
    unsafe {
        let setup::Setup::Connecting(owner) = &mut *place else {
            return setup::Completion::Stale;
        };
        complete(place.cast(), owner, done, false)
    }
}

unsafe fn complete<'d, K: kind::Flight, P: Copy, V: Copy, E: Copy>(
    tag: *mut setup::Setup,
    owner: &mut pending::raw::Owner<'d, K, P>,
    done: &Entry<flight::Complete<'d>, K, Result<V, E>>,
    closing: bool,
) -> setup::Completion<E> {
    // SAFETY: the caller selected this initialized owner and its enclosing tag.
    let pending = unsafe { occupied(owner) };
    let (fd, outcome) = match pending::raw::Owner::complete(pending, done) {
        Ok(ready) => ready,
        Err(stale) => {
            stale.into_uninit();
            return setup::Completion::Stale;
        }
    };
    fd.into_uninit();
    let (next, result) = match outcome {
        Ok(_) if !closing => (setup::Setup::Connected(()), setup::Completion::Ready),
        Ok(_) => (setup::Setup::Idle(()), setup::Completion::Cancelled),
        Err(cause) => (setup::Setup::Idle(()), setup::Completion::Failed(cause)),
    };
    // SAFETY: complete left the descriptor at the common payload start. The unit
    // specialization is exactly the common one-byte discriminant of this repr(C,u8) enum.
    unsafe { tag.write(next) };
    result
}

/// # Safety
/// Retain this generation's descriptor and address at their original locations until the flight ends.
pub(crate) unsafe fn created<
    'w,
    'd: 'w,
    ID: Identity + 'w,
    A: socket::Prepared,
    W: wire::Spec + 'w,
>(
    control: &mut types::Control<'w, 'd, ID, W>,
    made: slot::Occupied<'_, handles::CreatedSlot<'d>>,
    token: route::Erased<'d, kind::Socket>,
    opts: &option::Set,
    addr: &A,
    flights: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
) -> setup::Submission {
    let target = control.key.target();
    let place = ptr::from_mut(&mut control.engine.establish);
    // SAFETY: state exclusively owns its resident until the new variant is initialized.
    let setup::Setup::Creating(owner) = (unsafe { &mut *place }) else {
        return setup::Submission::Pending;
    };
    let cell = ptr::from_mut(owner);
    // SAFETY: the matched Creation owns this aligned extent and the original destruction right.
    let fd = match handles::CreatedSlot::join(made, unsafe { occupied(&mut *cell) }, token) {
        Ok(fd) => fd,
        Err(stale) => {
            stale.into_uninit();
            return setup::Submission::Pending;
        }
    };
    // SAFETY: the caller retains this address and descriptor for the native submission.
    let result = unsafe { flights.try_connect(driver, target, &fd, opts, addr) };
    fd.into_uninit();
    let (next, result) = match result {
        Ok(flight) => {
            // SAFETY: join installed the descriptor at the start of Creation's full extent.
            unsafe { pending::raw::Owner::install(&mut *cell.cast(), flight) }.into_uninit();
            (setup::Setup::Connecting(()), setup::Submission::Pending)
        }
        Err(cause) => (setup::Setup::Idle(()), setup::Submission::Failed(cause)),
    };
    // SAFETY: only the repr(C,u8) tag changes; its new payload is already initialized.
    unsafe { place.cast::<setup::Setup>().write(next) };
    result
}

pub trait Release<'d>: Sized {
    /// # Safety
    /// The withdrawn row owns this quiescent field's sole destruction right.
    unsafe fn retire<const NORMAL: bool, Tag: route::Tag>(
        owner: *mut Self,
        target: route::Operation<'d, Tag>,
    ) -> Result<(), dope_core::Errno>;
}

pub(crate) fn try_install<'p, 'd: 'p, ID: Identity>(
    mut place: slot::raw::Vacant<'p, setup::Owned<'d>>,
    listener: &socket::raw::Listener<'d, ID>,
    socket: socket::raw::Accepted,
    target: route::Operation<'d, ID>,
) -> Result<slot::Occupied<'p, setup::Owned<'d>>, (listener::AcceptError, Option<dope_core::Errno>)>
{
    let owner = place.get_mut().as_mut_ptr();
    // SAFETY: this vacant row exclusively lends its uninitialized stream field.
    let field = unsafe { &mut *(&raw mut (*owner).stream).cast::<MaybeUninit<_>>() };
    let mut stream = listener
        .try_install(socket, target, field)
        .map_err(|(cause, socket)| (listener::AcceptError::Stream(cause), socket.close().err()))?;
    // SAFETY: the vacant root field is disjoint from the initialized stream.
    let root = unsafe { &mut *(&raw mut (*owner).root).cast::<MaybeUninit<_>>() };
    if let Err(cause) = stream.get_mut().try_root_in(root) {
        return Err((
            listener::AcceptError::Ready(cause),
            socket::raw::Stream::retire(stream).err(),
        ));
    }
    stream.into_uninit();
    // SAFETY: both fields are initialized in place, and the stream transfers its destructor.
    Ok(unsafe { place.assume_init() })
}

pub(crate) fn close(owner: slot::Occupied<'_, setup::Owned<'_>>) -> Result<(), dope_core::Errno> {
    let place = owner.into_uninit().get_mut().as_mut_ptr();
    // SAFETY: the occupied owner transferred its stream's sole destructor; root is Copy.
    socket::raw::Stream::retire(unsafe { occupied(&mut (*place).stream) })
}

impl<'d> Release<'d> for setup::Owned<'d> {
    unsafe fn retire<const NORMAL: bool, Tag: route::Tag>(
        owner: *mut Self,
        _: route::Operation<'d, Tag>,
    ) -> Result<(), dope_core::Errno> {
        // SAFETY: this withdrawn row owns the quiescent stream and its sole destruction right.
        close(unsafe { occupied(&mut *owner) })
    }
}

impl<'d> Release<'d> for conn::Setup<'d> {
    unsafe fn retire<const NORMAL: bool, Tag: route::Tag>(
        setup: *mut Self,
        target: route::Operation<'d, Tag>,
    ) -> Result<(), dope_core::Errno> {
        if !NORMAL {
            // SAFETY: Finish established native quiescence before withdrawing this initialized owner.
            unsafe { ptr::drop_in_place(setup) };
            return Ok(());
        }
        // SAFETY: the completed field stays initialized and exclusively owned until this call.
        match unsafe { &mut *setup } {
            setup::Setup::Creating(owner) => {
                owner.ready_handle().set_target(target);
                // SAFETY: the withdrawn row transfers this creation's destruction right.
                handles::Creation::detach(unsafe { occupied(owner) });
            }
            setup::Setup::Idle(fd) | setup::Setup::Connected(fd) => {
                fd.ready_handle().set_target(target);
                // SAFETY: the withdrawn row transfers this descriptor's destruction right.
                drop(unsafe { occupied(fd) });
            }
            setup::Setup::Tuning(_) | setup::Setup::Connecting(_) => unreachable!("pending"),
        }
        Ok(())
    }
}

unsafe fn occupied<T>(value: &mut T) -> slot::Occupied<'_, T> {
    let place = ptr::from_mut(value).cast::<MaybeUninit<T>>();
    // SAFETY: the caller transfers this initialized field's sole destruction right for this loan.
    unsafe { slot::raw::Vacant::new(&mut *place).assume_init() }
}

const _: () = {
    assert!(
        mem::size_of::<handles::Creation<'_>>()
            >= mem::size_of::<pending::raw::Owner<'_, kind::Connect, ()>>()
    );
    assert!(
        mem::align_of::<handles::Creation<'_>>()
            == mem::align_of::<pending::raw::Owner<'_, kind::Connect, ()>>()
    );
    assert!(mem::align_of::<conn::Setup<'_>>() == mem::align_of::<handles::Descriptor<'_>>());
    assert!(
        mem::align_of::<pending::raw::Owner<'_, kind::Tuning>>()
            == mem::align_of::<handles::Descriptor<'_>>()
    );
    assert!(
        mem::align_of::<pending::raw::Owner<'_, kind::Connect, ()>>()
            == mem::align_of::<handles::Descriptor<'_>>()
    );
};
