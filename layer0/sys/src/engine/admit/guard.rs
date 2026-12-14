use crate::{engine::admit::Context, io::socket};
/// A reserved native submission slot, consumed before the host commits its flight.
pub trait Guard<C: Context>: Sized {
    fn socket(self, slot: C::Outbound, domain: socket::Domain, key: C::Key);
    fn accept_multi(self, listener: C::Target, key: C::Key);
    fn recv(self, slot: C::Target, key: C::Key);
    fn recv_msg(self, fd: &C::Datagram<'_>, key: C::Key);
    fn shutdown(self, slot: C::Target, key: C::Key);
}
