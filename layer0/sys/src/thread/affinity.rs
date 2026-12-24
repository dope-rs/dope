use crate::kernel;
use o3::{
    proof::{outcome, range},
    store::slot::Ordinal as _,
};
use std::{error, fmt, iter, num};

const WIDTH: usize = {
    use libc::c_ulong;
    c_ulong::BITS as usize
};
const WORDS: usize = 1024 / WIDTH;
type Word = range::Fitted<num::NonZeroU8, range::Degree<WORDS>>;
type Bit = range::Degree<{ WIDTH - 1 }>;

/// a set of CPUs as the kernel reads it
#[repr(transparent)]
pub struct Mask([libc::c_ulong; WORDS]);

impl Mask {
    pub const EMPTY: Self = Self([0; WORDS]);

    /// the first `count` CPUs, for a system that reports only how many
    pub fn first(count: num::NonZeroUsize) -> Self {
        let mut mask = Self::EMPTY;
        for (at, word) in mask.0.iter_mut().enumerate() {
            let left = count.get().saturating_sub(at * WIDTH);
            *word = if left < WIDTH { (1 << left) - 1 } else { !0 };
        }
        mask
    }

    pub fn single(cpu: Cpu) -> Self {
        let mut mask = Self::EMPTY;
        *(&mut mask.0).at(cpu.word.fit()) = 1 << cpu.bit.get();
        mask
    }

    pub fn insert(&mut self, cpu: Cpu) -> Result<Cpu, Cpu> {
        let word = (&mut self.0).at(cpu.word.fit());
        let bit = 1 << cpu.bit.get();
        if *word & bit != 0 {
            return Err(cpu);
        }
        *word |= bit;
        Ok(cpu)
    }
}

/// a CPU from an affinity mask
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Cpu {
    word: Word,
    bit: range::Fitted<u8, Bit>,
}

const _: () = assert!(size_of::<Cpu>() == 2);

impl fmt::Display for Cpu {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        u64::from(*self).fmt(f)
    }
}

impl From<Cpu> for u64 {
    fn from(cpu: Cpu) -> Self {
        cpu.word.prior().get() as u64 * WIDTH as u64 + Self::from(cpu.bit.get())
    }
}

/// why a number names no CPU left in the set
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Lookup {
    Outside(outcome::Diverge<u64, outcome::Dearth<u64, range::Fitted<u8, range::Degree<WORDS>>>>),
    Taken,
}

/// the CPUs of a set, from either end
pub struct Cpus<const N: usize>(Mask);

impl<const N: usize> Cpus<N> {
    const COUNT: range::Fitted<usize, range::Degree<N>> = range::Fitted::FULL;

    pub const fn new(mask: Mask) -> Self {
        Self(mask)
    }

    /// remaining CPU by native number without consuming it
    pub fn lookup(&self, id: u16) -> Result<Cpu, Lookup> {
        let word = Self::COUNT
            .fit::<u8, range::Degree<WORDS>>()
            .amount(u64::from(id) / WIDTH as u64 + 1)
            .map_err(Lookup::Outside)?;
        let bit = Bit::mask(usize::from(id)).fit();
        if *(&self.0.0).at(word.fit()) & (1_u64 << bit.get()) == 0 {
            return Err(Lookup::Taken);
        }
        Ok(Cpu { word, bit })
    }

    fn take(&mut self, word: Word, bit: u32) -> Cpu {
        let cpu = Cpu {
            word,
            bit: Bit::mask(bit as usize).fit(),
        };
        *(&mut self.0.0).at(word.fit()) &= !(1 << cpu.bit.get());
        cpu
    }

    fn words() -> impl DoubleEndedIterator<Item = Word> {
        Self::COUNT.fit::<u8, range::Degree<WORDS>>().walk()
    }
}

impl<const N: usize> Iterator for Cpus<N> {
    type Item = Cpu;

    fn next(&mut self) -> Option<Cpu> {
        for word in Self::words() {
            if let Some(bits) = num::NonZero::new(*(&self.0.0).at(word.fit())) {
                return Some(self.take(word, bits.trailing_zeros()));
            }
        }
        None
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        use libc::c_ulong;
        let active = &self.0.0[..N];
        let left = active.iter().copied().map(c_ulong::count_ones).sum::<u32>() as usize;
        (left, Some(left))
    }
}

impl<const N: usize> DoubleEndedIterator for Cpus<N> {
    fn next_back(&mut self) -> Option<Cpu> {
        for word in Self::words().rev() {
            if let Some(bits) = num::NonZero::new(*(&self.0.0).at(word.fit())) {
                return Some(self.take(word, bits.ilog2()));
            }
        }
        None
    }
}

impl<const N: usize> ExactSizeIterator for Cpus<N> {}
impl<const N: usize> iter::FusedIterator for Cpus<N> {}

/// why the CPUs were not read or a thread not bound
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Query,
    Current(kernel::Error),
    Bind { cpu: Cpu, fault: kernel::Error },
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Query => f.write_str("the system does not say how many CPUs it has"),
            Self::Current(cause) => write!(f, "the CPUs of this process are not known: {cause}"),
            Self::Bind { cpu, fault } => write!(f, "no worker on CPU {cpu}: {fault}"),
        }
    }
}

impl error::Error for Error {}
