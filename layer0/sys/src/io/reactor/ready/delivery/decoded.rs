#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Decoded<K> {
    Public(K),
    Shutdown(register::Interest),
    Empty,
}
use crate::engine::register;
