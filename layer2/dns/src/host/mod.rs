mod sealed;
pub use sealed::name::Name;

use o3::buffer::write::consume;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Error {
    NoLabels,
    Capacity(consume::Error),
    NameLength {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    LabelLength {
        index: usize,
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    LabelHyphen {
        index: usize,
        offset: usize,
    },
    LabelCharacter {
        index: usize,
        offset: usize,
        value: u8,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mismatch {
    LabelLength {
        index: usize,
        actual: usize,
        expected: usize,
    },
    LabelByte {
        index: usize,
        offset: usize,
        actual: u8,
        expected: u8,
    },
    ExtraLabel {
        index: usize,
        actual: usize,
    },
    MissingLabel {
        index: usize,
        expected: usize,
    },
}
