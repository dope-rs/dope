use dope_manifold::desk;

/// a server, and the pool's own state
pub struct Address<U: desk::Pool> {
    pub peer: dope_dns::Target,
    pub own: U::Own,
}
