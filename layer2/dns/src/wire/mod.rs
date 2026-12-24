mod half;
pub(crate) mod query;
mod reader;
mod talk;

pub use half::Half;
pub(crate) use reader::Reader;
pub(crate) use talk::Talk;

use crate::name;
use std::fmt;

pub(crate) const MOST: usize = 2 + HEAD + name::WIRE + 4;
const HEAD: usize = 12;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    Four = 1,
    Six = 28,
}

#[derive(Clone, Copy)]
pub struct Question {
    pub name: crate::Name,
    pub kind: Kind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Flaw {
    pub at: usize,
    pub why: Why,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Why {
    Short,
    Id,
    Flags,
    Echo,
    Label,
    Pointer,
    Name,
    Data,
    Chain,
}

impl fmt::Display for Flaw {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let why = match self.why {
            Why::Short => "it ends too early",
            Why::Id => "the number of another question",
            Why::Flags => "no answer by its flags",
            Why::Echo => "another question than ours",
            Why::Label => "a label that is none",
            Why::Pointer => "a pointer that goes forward, or one too many",
            Why::Name => "a name that is too long",
            Why::Data => "a record of the wrong length",
            Why::Chain => "aliases that lead nowhere",
        };
        write!(f, "{why}, at byte {}", self.at)
    }
}
