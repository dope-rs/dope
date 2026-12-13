use crate::{
    reactor::read::{Call, Context, Family},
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
    fn accept(file: Self::File, key: C::Key, addr: Option<C::Peer>, flow: C::Flow) -> Self;
    fn recv(file: Self::File, key: C::Key) -> Self;
    fn message(file: Self::File, key: C::Key, datagram: C::Datagram) -> Self;
}
