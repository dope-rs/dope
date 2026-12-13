use crate::network::{
    Owned,
    conn::{pool::change, state},
    listener,
};
use dope_core::{
    dope_sys::{
        engine::admit,
        io::reactor::event::{Connect, kind},
    },
    driver::{
        self,
        route::{self, Identity},
        schedule::ready,
    },
    io::{
        event::Entry,
        fd::handles,
        socket::{self, pending},
    },
};
use o3::{
    base::cell::region,
    mem::{self, slot},
};
use std::{
    mem::{align_of, size_of},
    task::Poll,
};

/// The C layout keeps each native owner at the same payload address through completion.
#[repr(C, u8)]
pub(crate) enum Phase<C = (), D = (), T = (), N = ()> {
    Creating(C),
    Idle(D),
    Tuning(T),
    Connecting(N),
    Connected(D),
}

type State<'d> = Phase<
    handles::Creation<'d>,
    handles::Descriptor<'d>,
    pending::Owner<'d, kind::Tuning>,
    pending::Owner<'d, kind::Connect>,
>;

type Space<'a, 'd> = slot::Vacant<'a, State<'d>, (), slot::Tagged>;

#[repr(transparent)]
pub struct Setup<'d>(Option<State<'d>>);

pub(crate) enum Completion<E = dope_core::Errno> {
    Ready,
    Failed(E),
    Cancelled,
    Stale,
}

pub trait Native<'d>: Sized {
    type Saved: Copy;

    fn finish(owner: slot::Occupied<'_, Self>) -> Result<(), dope_core::Errno>;

    fn retire<Tag: route::Tag>(
        retired: change::Retired<'_, 'd, Self, Tag>,
    ) -> Result<(), dope_core::Errno> {
        Self::finish(retired.into_parts().0)
    }

    const RECYCLED: bool;
    type Fd: socket::raw::Endpoint<'d>;

    fn fd(&self) -> Option<&Self::Fd>;
    fn ready(
        &self,
    ) -> (
        <Self::Fd as socket::raw::Endpoint<'d>>::Receiver,
        ready::Target<'d>,
    );

    fn receiver(&self) -> <Self::Fd as socket::raw::Endpoint<'d>>::Receiver {
        self.ready().0
    }

    fn wake_target(&self) -> ready::Target<'d> {
        self.ready().1
    }
    fn is_connected(&self) -> bool;

    fn stream<'a>(_: &'a Self::Fd) -> Option<&'a socket::raw::Stream<'d>> {
        None
    }

    fn cancel(
        &mut self,
        receiver: <Self::Fd as socket::raw::Endpoint<'d>>::Receiver,
        close: &mut state::Close,
        driver: &mut driver::Local<'d>,
    ) -> Result<Poll<Self::Saved>, admit::Error<crate::CancelReject>>;
}

impl<'d> Native<'d> for Owned<'d> {
    type Saved = ();

    fn finish(owner: slot::Occupied<'_, Self>) -> Result<(), dope_core::Errno> {
        close(owner)
    }

    const RECYCLED: bool = true;
    type Fd = socket::raw::Stream<'d>;

    fn fd(&self) -> Option<&Self::Fd> {
        Some(&self.0)
    }

    fn stream<'a>(fd: &'a Self::Fd) -> Option<&'a socket::raw::Stream<'d>> {
        Some(fd)
    }

    fn ready(
        &self,
    ) -> (
        <Self::Fd as socket::raw::Endpoint<'d>>::Receiver,
        ready::Target<'d>,
    ) {
        (socket::raw::Endpoint::receiver(&self.0), self.1)
    }

    fn is_connected(&self) -> bool {
        true
    }

    fn cancel(
        &mut self,
        _: <Self::Fd as socket::raw::Endpoint<'d>>::Receiver,
        _: &mut state::Close,
        _: &mut driver::Local<'d>,
    ) -> Result<Poll<()>, admit::Error<crate::CancelReject>> {
        Ok(Poll::Ready(()))
    }
}

impl<'d> Native<'d> for Setup<'d> {
    type Saved = ready::Handle<'d>;

    fn finish(owner: slot::Occupied<'_, Self>) -> Result<(), dope_core::Errno> {
        drop(owner);
        Ok(())
    }

    fn retire<Tag: route::Tag>(
        retired: change::Retired<'_, 'd, Self, Tag>,
    ) -> Result<(), dope_core::Errno> {
        let (setup, receiver, target) = retired.into_parts();
        receiver.set_target(target);
        if let Some(Phase::Creating(owner)) = setup.into_inner().0 {
            owner.detach();
        }
        Ok(())
    }

    const RECYCLED: bool = false;
    type Fd = handles::Descriptor<'d>;
    fn fd(&self) -> Option<&handles::Descriptor<'d>> {
        Some(match self.0.as_ref()? {
            Phase::Creating(_) => return None,
            Phase::Idle(fd) | Phase::Connected(fd) => fd,
            Phase::Tuning(owner) => owner.fd(),
            Phase::Connecting(owner) => owner.fd(),
        })
    }

    fn ready(&self) -> (ready::Handle<'d>, ready::Target<'d>) {
        let handle = self.ready_handle();
        (handle, handle.target())
    }

    fn is_connected(&self) -> bool {
        matches!(self.0, Some(Phase::Connected(_)))
    }

    fn cancel(
        &mut self,
        receiver: ready::Handle<'d>,
        close: &mut state::Close,
        driver: &mut driver::Local<'d>,
    ) -> Result<Poll<ready::Handle<'d>>, admit::Error<crate::CancelReject>> {
        let result = match &mut self.0 {
            Some(Phase::Tuning(owner)) if close.can_cancel() => owner.try_cancel(driver),
            Some(Phase::Connecting(owner)) if close.can_cancel() => owner.try_cancel(driver),
            Some(Phase::Tuning(_) | Phase::Connecting(_)) => return Ok(Poll::Pending),
            None | Some(Phase::Creating(_) | Phase::Idle(_) | Phase::Connected(_)) => {
                return Ok(Poll::Ready(receiver));
            }
        };
        match result {
            Ok(()) => {
                close.mark_cancel();
                Ok(Poll::Pending)
            }
            Err(error @ admit::Error::Full(_)) => Err(error),
            Err(error @ admit::Error::Rejected(_)) => {
                close.deny_cancel();
                Err(error)
            }
        }
    }
}

impl<'d> Setup<'d> {
    pub(crate) fn new(state: State<'d>) -> Self {
        Self(Some(state))
    }

    pub(crate) fn take(&mut self) -> Option<(State<'d>, Space<'_, 'd>)> {
        let owner = mem::raw::Storage::select(&mut self.0).break_value()?;
        Some(owner.take())
    }

    pub(crate) fn ready_handle(&self) -> ready::Handle<'d> {
        let Some(state) = self.0.as_ref() else {
            unreachable!("setup")
        };
        let fd = match state {
            Phase::Creating(owner) => return owner.ready_handle(),
            Phase::Idle(fd) | Phase::Connected(fd) => fd,
            Phase::Tuning(owner) => owner.fd(),
            Phase::Connecting(owner) => owner.fd(),
        };
        socket::raw::Endpoint::receiver(fd)
    }
}

const _: () = {
    assert!(size_of::<Option<Phase>>() == 1);
    assert!(align_of::<Option<Phase>>() == 1);
    assert!(size_of::<Setup<'_>>() == 4 * size_of::<usize>());
};

pub(crate) fn tuned<'d>(
    state: &mut Setup<'d>,
    done: &Entry<'d, kind::Tuning, Result<u32, dope_core::Errno>>,
    closing: bool,
) -> Completion {
    let Some((phase, space)) = state.take() else {
        return Completion::Stale;
    };
    let result = match phase {
        Phase::Tuning(owner) => owner.complete(done).map_err(Phase::Tuning),
        stale => Err(stale),
    };
    complete(space, result, closing)
}

pub(crate) fn connected<'d>(
    state: &mut Setup<'d>,
    done: &Entry<'d, kind::Connect, Result<(), Connect>>,
) -> Completion<Connect> {
    let Some((phase, space)) = state.take() else {
        return Completion::Stale;
    };
    let result = match phase {
        Phase::Connecting(owner) => owner.complete(done).map_err(Phase::Connecting),
        stale => Err(stale),
    };
    complete(space, result, false)
}

fn complete<'d, V, E>(
    space: Space<'_, 'd>,
    outcome: Result<(handles::Descriptor<'d>, Result<V, E>), State<'d>>,
    closing: bool,
) -> Completion<E> {
    let (next, result) = match outcome {
        Ok((fd, Ok(_))) if !closing => (Phase::Connected(fd), Completion::Ready),
        Ok((fd, Ok(_))) => (Phase::Idle(fd), Completion::Cancelled),
        Ok((fd, Err(cause))) => (Phase::Idle(fd), Completion::Failed(cause)),
        Err(stale) => (stale, Completion::Stale),
    };
    space.insert(next);
    result
}

pub(crate) fn try_install<'p, 'd: 'p, ID: Identity, B>(
    place: slot::Vacant<'p, Owned<'d>, B>,
    listener: &socket::raw::Listener<'d, ID>,
    socket: socket::raw::Accepted,
    target: route::Operation<'d, ID>,
) -> Result<slot::Occupied<'p, Owned<'d>, B>, (listener::AcceptError, Option<dope_core::Errno>)> {
    region::Seed::scope(&mut (), |seed, ()| {
        let (stream, root, join) = place.split(seed);
        let mut stream =
            listener
                .try_install(socket, target, stream)
                .map_err(|(cause, socket)| {
                    (listener::AcceptError::Stream(cause), socket.close().err())
                })?;
        match stream.get_mut().try_root() {
            Ok(target) => Ok(join.insert(stream, root.insert(target))),
            Err(cause) => Err((
                listener::AcceptError::Ready(cause),
                socket::raw::Stream::retire(stream).err(),
            )),
        }
    })
}

pub(crate) fn close<B>(owner: slot::Occupied<'_, Owned<'_>, B>) -> Result<(), dope_core::Errno> {
    socket::raw::Stream::retire(owner.split().0)
}

const _: () = {
    assert!(size_of::<handles::Creation<'_>>() >= size_of::<pending::Owner<'_, kind::Connect>>());
    assert!(align_of::<handles::Creation<'_>>() == align_of::<pending::Owner<'_, kind::Connect>>());
    assert!(align_of::<Setup<'_>>() == align_of::<handles::Descriptor<'_>>());
    assert!(
        align_of::<pending::Owner<'_, kind::Tuning>>() == align_of::<handles::Descriptor<'_>>()
    );
    assert!(
        align_of::<pending::Owner<'_, kind::Connect>>() == align_of::<handles::Descriptor<'_>>()
    );
};
