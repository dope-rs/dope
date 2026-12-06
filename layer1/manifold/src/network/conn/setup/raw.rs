use crate::network::{
    conn::{self, setup, slot::types},
    wire,
};
use dope_core::{
    dope_sys::io::reactor::event::{Connect, Entry, kind},
    driver::{
        self,
        retained::flight,
        route::{self, Identity, kind::Flight},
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

unsafe fn complete<'d, K: Flight, P: Copy, V: Copy, E: Copy>(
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
