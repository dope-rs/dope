use dope_sys::io::reactor::submit::Slot;
use o3::{buffer::storage::provided::native, mem::slot};
use std::convert::Infallible;

use dope_sys::{
    engine::{self, Rejected, admit::Boot, ring::config::Build},
    io::{
        Close,
        reactor::{complete, ready::Fault},
    },
    memory::Receive,
    table::Install,
};

use crate::{Backend, reactor::ready::store::Create, ring::Ring};

type Error<'p> = Rejected<'p, Create, (Infallible, Slot), Infallible, Infallible>;

impl engine::Native for Backend {
    const SYNC_CLOSE: bool = true;

    type Ring<T: complete::Token> = Ring<T>;
    type Poll = Fault;
    type Update = Install<u32>;
    type Pool = (native::raw::Address, Receive);
    type Refuse<T: complete::Token> = Create;
    type Removed = Infallible;
    type Kept<T: complete::Token> = Infallible;
    type Freed<T: complete::Token> = Infallible;
    type Stopped<T: complete::Token> = Infallible;

    fn try_new<'p, T, Q>(
        config: Build,
        recovery: &'p mut engine::Recovery<Infallible, Infallible, Q>,
    ) -> Result<Boot<(Ring<T>, Self::Pool, slot::Vacant<'p, Q>)>, Error<'p>>
    where
        T: complete::Token,
    {
        let (ring, pool) = Ring::try_new(config).map_err(Rejected::Refused)?;
        Ok(recovery.ready(ring, pool))
    }

    fn try_stop<T: complete::Token>(
        ring: Ring<T>,
        _: (native::raw::Address, Receive),
    ) -> Result<(), Infallible> {
        ring.try_close()
    }
}
