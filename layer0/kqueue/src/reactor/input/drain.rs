use std::{marker::PhantomData, ops::ControlFlow, ptr::NonNull};

use dope_sys::{
    Buffer as _,
    io::{
        fd::Fd as _,
        reactor::{complete::Vacancy, read, read::Outcome},
        socket,
        socket::{Prepare as _, accept, addr},
    },
    memory,
    memory::buffer::Pool as _,
    table,
    table::Files as _,
};

use crate::{
    Backend,
    reactor::input::{Call, File, entry::Action},
    store::{
        buffer::{Buffer, Pool},
        table::Files,
    },
};

pub(in crate::reactor::input) struct Drain<T>(PhantomData<fn() -> T>);

impl<C, L, E> Drain<(C, L, E)>
where
    C: read::Context,
    L: memory::raw::Layout,
    E: read::Complete<
            Key = C::Key,
            Flow = C::Flow,
            Accepted = <C::Slots as table::raw::Slots>::Accepted,
            Buffer = Buffer,
        >,
{
    /// # Safety
    /// Accepted address pointers retain exclusive storage through completion.
    /// Datagram reads retain an admitted metadata and payload pool layout.
    pub(super) unsafe fn resume(
        files: &mut Files<C::Slots>,
        pool: &Pool<L>,
        call: Call<C>,
        vacant: impl Vacancy<Event = E>,
    ) -> Result<Outcome, <C::Slots as table::raw::Slots>::Missing> {
        match call.0 {
            Action::Accept(accept) => unsafe {
                Self::accept(
                    files,
                    accept.header.file,
                    accept.header.key,
                    accept.addr,
                    accept.flow,
                    vacant,
                )
            },
            Action::Recv(header) => unsafe {
                Self::recv::<false>(files, pool, header.file, header.key, vacant)
            },
            Action::Message(header) => unsafe {
                Self::recv::<true>(files, pool, header.file, header.key, vacant)
            },
        }
    }

    unsafe fn accept(
        files: &mut Files<C::Slots>,
        file: File<C>,
        key: E::Key,
        addr: Option<NonNull<addr::Storage>>,
        flow: E::Flow,
        vacant: impl Vacancy<Event = E>,
    ) -> Result<Outcome, <C::Slots as table::raw::Slots>::Missing> {
        let file = files.try_socket(file)?;
        // SAFETY: the registered owner retains this exclusive address through completion.
        let addr = addr.map(|mut addr| unsafe { addr.as_mut() });
        let result = socket::raw::Open::accept(file, addr);
        let failure = match result {
            Err(accept::Error::Syscall(errno)) if errno.is_block() => return Ok(Outcome::Rearm),
            Err(error) => error,
            Ok(accepted) => match files.establish(accepted) {
                Ok(accepted) => {
                    vacant.push(E::accepted(key, accepted, flow));
                    return Ok(if flow == E::LAST {
                        Outcome::Terminal
                    } else {
                        Outcome::Yield
                    });
                }
                Err(accepted) => accept::Error::Capacity {
                    close: Backend::close(Backend::into_fd(accepted)),
                },
            },
        };
        vacant.push(E::rejected(key, failure, flow));
        Ok(if flow == E::LAST {
            Outcome::Terminal
        } else {
            Outcome::Rearm
        })
    }

    /// # Safety
    /// When `MESSAGE` is true, the pool retains the admitted datagram layout.
    unsafe fn recv<const MESSAGE: bool>(
        files: &Files<C::Slots>,
        pool: &Pool<L>,
        file: File<C>,
        key: E::Key,
        vacant: impl Vacancy<Event = E>,
    ) -> Result<Outcome, <C::Slots as table::raw::Slots>::Missing> {
        let file = files.try_socket(file)?;
        let Some(mut buffer) = pool.take() else {
            return Ok(Outcome::Blocked);
        };
        let received = if MESSAGE {
            // SAFETY: the caller proves the datagram layout for this specialization.
            unsafe { socket::raw::Receive::receive(file, buffer.output()) }
                .map(ControlFlow::Continue)
        } else {
            socket::raw::Receive::recv(file, buffer.output())
        };
        let errno = match received {
            Ok(ControlFlow::Continue(())) => {
                vacant.push(E::received(key, buffer, E::MORE));
                return Ok(Outcome::Yield);
            }
            Ok(ControlFlow::Break(())) => {
                drop(buffer);
                vacant.push(E::control(key, Ok(()), E::LAST));
                return Ok(Outcome::Terminal);
            }
            Err(error) => error,
        };
        drop(buffer);
        if errno.is_block() {
            return Ok(Outcome::Rearm);
        }
        vacant.push(E::control(key, Err(errno), E::MORE));
        Ok(Outcome::Rearm)
    }
}
