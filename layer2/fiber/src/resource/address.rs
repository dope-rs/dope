use dope_manifold::{desk, io::layer};

/// a server, how it is reached, and the pool's own state
pub struct Address<U: desk::Pool, T: layer::Client> {
    pub peer: dope_dns::Target,
    /// `None`: in the clear
    pub tls: Option<T::Side>,
    pub own: U::Own,
}
