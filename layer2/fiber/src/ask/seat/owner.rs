use crate::sealed::number;

#[derive(Clone, Copy, Default)]
pub struct Owner {
    pub(crate) asks: Option<number::Number>,
    pub(crate) holds: Option<number::Number>,
}
