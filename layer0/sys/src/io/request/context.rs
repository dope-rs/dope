/// Typed inputs whose authority is preserved during native request lowering.
pub trait Context {
    type Target: Copy + Into<[u8; 3]> + for<'a, 'd> From<&'a Self::Datagram<'d>>;
    type Outbound: Copy + Into<[u8; 3]>;
    type Datagram<'d>;
}
