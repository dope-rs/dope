use dope_manifold::io;

/// a protocol that can run over TLS
pub trait Secure<'d, S>: io::Protocol<'d> {
    /// TLS settings for this door, `None` for cleartext
    fn tls(host: &mut Self::Host, hold: &mut Self::Hold, door: u8) -> Option<S>;

    /// called when TLS ends the connection
    fn broken(_: &mut Self::Host, _: crate::Fault) {}
}
