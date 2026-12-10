use std::ptr::NonNull;

use crate::{
    io::{
        reactor::read::{Call, Context, Family},
        socket::addr,
    },
    table::registry,
};

/// Native read records retaining the original descriptor and routed operation.
pub trait Entry<C: Context>:
    registry::Entry<
        Echo = C::Key,
        Family = Family,
        Call: Call<Key = C::Key, File = <Self as registry::Entry>::File>,
    >
{
    fn accept(
        file: Self::File,
        key: C::Key,
        addr: Option<NonNull<addr::Storage>>,
        flow: C::Flow,
    ) -> Self;
    fn recv(file: Self::File, key: C::Key) -> Self;
    fn message(file: Self::File, key: C::Key) -> Self;
}
