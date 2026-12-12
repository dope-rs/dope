/// Opcode capability rejection or the exact probe registration failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Unsupported<C, E> {
    Opcode(C),
    Register(E),
}
