use crate::{
    Backend,
    reactor::{Engine, Key, Slot},
    sockets::Handle,
};
use dope_sys::{
    Errno,
    engine::admit::{self, Admit as _},
    io::{
        reactor::ready::store::{State as _, submit},
        request,
        socket::{addr, option},
    },
    table::Files as _,
};
use o3::depot::capacity::Limit;

impl<C, const N: usize> admit::raw::Socket<C, N> for Engine<C>
where
    C: submit::Context<Handle = Handle> + admit::Context<Native = Backend, Key = Key<C>>,
    C::Inputs: request::Context<Target = Slot<C>, Outbound = C::Outbound>,
{
    unsafe fn connect<I, O>(
        &mut self,
        input: I,
        slot: Slot<C>,
        options: Option<(Limit<N>, O)>,
        address: addr::Addr<'_>,
        retry: &mut bool,
    ) -> Result<C::Output, C::Error>
    where
        C: admit::raw::Flight<I>,
        <C as admit::Context>::Key: for<'a> From<&'a C::Reserved>,
        O: option::Cursor,
    {
        // SAFETY: native admission does not touch the host's exclusively lent free list.
        let front = unsafe { C::front(input) }?;
        let permit = match self.try_admit() {
            Ok(permit) => permit,
            Err(full) => {
                *retry = true;
                return Err(full.into());
            }
        };
        if let Some((_, options)) = options {
            permit.state.set(slot, Some(options))?;
        }
        let reserved: C::Reserved = front.into();
        // SAFETY: the caller retains the exact address and descriptor until completion.
        unsafe {
            admit::raw::Retain::<C>::connect(
                permit,
                slot,
                address,
                <<C as admit::Context>::Key as From<&C::Reserved>>::from(&reserved),
            )
        };
        Ok(reserved.into())
    }

    unsafe fn tune<I, O, D, R, E>(
        &mut self,
        _input: I,
        fd: D,
        slot: Slot<C>,
        options: Option<(Limit<N>, O)>,
        _retry: &mut bool,
    ) -> Result<R, E>
    where
        C: admit::raw::Flight<I>,
        <C as admit::Context>::Key: for<'a> From<&'a C::Reserved>,
        O: option::Cursor,
        R: From<D> + From<(D, C::Output, <C::Native as admit::Native>::Permit)>,
        E: From<(D, C::Error)>,
    {
        match self.state.set(slot, options.map(|(_, options)| options)) {
            Ok(()) => Ok(fd.into()),
            Err(cause) => Err((fd, C::Error::from(cause)).into()),
        }
    }

    unsafe fn peer<I, D, R, E>(
        &mut self,
        _input: I,
        fd: D,
        slot: Slot<C>,
        _retry: &mut bool,
    ) -> Result<R, E>
    where
        C: admit::raw::Flight<I>,
        <C as admit::Context>::Key: for<'a> From<&'a C::Reserved>,
        R: From<(D, u32)> + From<(D, C::Output, <C::Native as admit::Native>::Permit)>,
        E: From<(D, C::Error)>,
    {
        let Some(native) = self.state.view().files.borrow(slot) else {
            return Err((fd, C::Error::from(Errno::BAD_DESCRIPTOR)).into());
        };
        match Backend::peer_uid(native) {
            Ok(uid) => Ok((fd, uid).into()),
            Err(cause) => Err((fd, C::Error::from(cause)).into()),
        }
    }
}
