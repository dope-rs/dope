use crate::{
    io::{self, layer},
    worker,
};

/// a protocol that may be kept secret
pub trait Secure<'d, S>: io::Protocol<'d, Host: worker::Host> {
    /// the most that it has to see at once; a layer's window holds as much and a record
    const PIECE: usize = Self::RX;

    /// the settings behind this door, `None` in the clear
    fn tls(host: &mut Self::Host, hold: &mut Self::Hold, door: u8) -> Option<S>;

    /// called when TLS has ended the connection
    fn broken(_: &mut Self::Host, _: layer::Fault) {}
}
