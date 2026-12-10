use crate::{
    Backend,
    reactor::{Engine, Key, Slot},
    sockets::Handle,
};
use dope_sys::{
    Errno,
    engine::admit::{self, Admit as _},
    io::{
        reactor::ready,
        request,
        socket::{addr, option},
    },
    table::Files as _,
};
use o3::depot::capacity::Limit;

impl<C, I, const N: usize> admit::raw::Socket<C, I, N> for Engine<C>
where
    C: ready::Driver<Handle = Handle>
        + admit::Context<Native = Backend, Key = Key<C>>
        + admit::raw::Flight<I>,
    C::Inputs: request::Context<Target = Slot<C>, Outbound = C::Outbound>,
    <C as admit::Context>::Key: for<'a> From<&'a C::Reserved>,
{
    unsafe fn connect<O: option::Cursor>(
        &mut self,
        input: I,
        slot: Slot<C>,
        options: Option<(Limit<N>, O)>,
        address: addr::Addr<'_>,
        retry: &mut bool,
    ) -> Result<C::Output, C::Error> {
        // SAFETY: native admission does not touch the host's exclusively lent free list.
        let front = unsafe { C::front(input) }?;
        let permit = self.try_admit().map_err(|full| full.retry(retry))?;
        if let Some((_, options)) = options {
            permit.state.set(slot, Some(options))?;
        }
        let reserved: C::Reserved = front.into();
        // SAFETY: the caller retains the exact address and descriptor until completion.
        unsafe { admit::raw::Retain::<C>::connect(permit, slot, address, (&reserved).into()) };
        Ok(reserved.into())
    }

    unsafe fn tune<O, D, R, E>(
        &mut self,
        _input: I,
        fd: D,
        slot: Slot<C>,
        options: Option<(Limit<N>, O)>,
        _retry: &mut bool,
    ) -> Result<R, E>
    where
        O: option::Cursor,
        R: From<D> + From<(D, C::Output, <C::Native as admit::Native>::Permit)>,
        E: From<(D, C::Error)>,
    {
        match self.state.set(slot, options.unzip().1) {
            Ok(()) => Ok(fd.into()),
            Err(cause) => Err((fd, C::Error::from(cause)).into()),
        }
    }

    unsafe fn peer<D, R, E>(
        &mut self,
        _input: I,
        fd: D,
        slot: Slot<C>,
        _retry: &mut bool,
    ) -> Result<R, E>
    where
        R: From<(D, u32)> + From<(D, C::Output, <C::Native as admit::Native>::Permit)>,
        E: From<(D, C::Error)>,
    {
        let Some(native) = self.state.files.borrow(slot) else {
            return Err((fd, C::Error::from(Errno::BAD_DESCRIPTOR)).into());
        };
        match crate::raw::peer_uid(native) {
            Ok(uid) => Ok((fd, uid).into()),
            Err(cause) => Err((fd, C::Error::from(cause)).into()),
        }
    }
}
