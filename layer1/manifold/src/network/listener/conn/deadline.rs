use dope_core::driver::schedule::clock;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[repr(u8)]
pub enum Kind {
    Inbound,
    Send,
    Absolute,
    Drain,
    Application,
}

impl Kind {
    pub(in crate::network::listener) const COUNT: usize = 5;
    pub(in crate::network::listener) const ALL: [Self; Self::COUNT] = [
        Self::Inbound,
        Self::Send,
        Self::Absolute,
        Self::Drain,
        Self::Application,
    ];

    pub(in crate::network::listener) const fn index(self) -> usize {
        self as usize
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Disabled,
    Sealed,
    Overflow(clock::Range),
}
