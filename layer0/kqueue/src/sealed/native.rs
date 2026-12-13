use o3::{buffer::storage::provided::native, mem::slot};
use std::convert::Infallible;

use dope_sys::{
    engine::{self, Rejected, ring::config::Build},
    io::{
        Close,
        reactor::{complete, ready::Fault},
    },
    memory::buffer,
    table::Install,
};

use crate::{
    Backend,
    reactor::ready::store::Create,
    ring::{Ring, Slot},
};

type Error<'p> = Rejected<'p, Create, (Infallible, Slot), Infallible, Infallible>;

impl engine::raw::Native for Backend {
    const SYNC_CLOSE: bool = true;

    type Ring<T: complete::Token, L: buffer::Receive> = Ring<T, L>;
    type Slot = Slot;
    type Poll = Fault;
    type Update = Install<u32>;
    type Pool<L: buffer::Receive> = (native::raw::Address, L);
    type Refuse<T: complete::Token, L: buffer::Canary> = Create;
    type Removed = Infallible;
    type Kept<T: complete::Token, L: buffer::Canary> = Infallible;
    type Freed<T: complete::Token, L: buffer::Canary> = Infallible;
    type Stopped<T: complete::Token, L: buffer::Receive, S> = Infallible;

    unsafe fn try_new<'p, T, L, Q>(
        config: Build<L>,
        recovery: &'p mut engine::raw::Recovery<Infallible, Infallible, Q>,
    ) -> Result<(Ring<T, L>, Self::Pool<L>, slot::Vacant<'p, Q>), Error<'p>>
    where
        T: complete::Token,
        L: buffer::Canary,
    {
        let (ring, pool) = Ring::try_new(config).map_err(Rejected::Refused)?;
        Ok((ring, pool, recovery.ready()))
    }

    fn try_stop<T: complete::Token, L: buffer::Receive, S>(
        ring: Ring<T, L>,
        _: (native::raw::Address, L),
        _: Box<[S]>,
    ) -> Result<(), Infallible> {
        ring.try_close()
    }
}
