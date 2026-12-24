use dope_sys::kernel;
use o3::proof::region;
use std::hash::{self, Hasher as _};

mod sip;

pub use sip::Sip;

/// the key that a worker's other keys derive from
#[derive(Eq, PartialEq)]
#[repr(transparent)]
pub struct Seed(Key);

impl Seed {
    pub fn new() -> Result<Self, kernel::Error> {
        use dope_sys::System;
        let mut bytes = [0; _];
        System::fill(&mut bytes)?;
        Ok(Self::from_bytes(bytes))
    }

    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        let [a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p] = bytes;
        Self(Key([
            u64::from_ne_bytes([a, b, c, d, e, f, g, h]),
            u64::from_ne_bytes([i, j, k, l, m, n, o, p]),
        ]))
    }

    pub fn derive(&self, domain: Domain) -> Self {
        Self(self.0.derive(domain))
    }
}

/// what a key is for; no two uses may share one
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Domain {
    name: [u8; 8],
    instance: u64,
}

impl Domain {
    pub const fn new(name: [u8; 8], instance: u64) -> Self {
        Self { name, instance }
    }
}

/// a hash key that outsiders cannot steer
#[derive(Clone)]
pub struct Salt(Key, region::Inborn);

impl Salt {
    pub fn from_seed(seed: &Seed, domain: Domain) -> Self {
        Self(seed.0.derive(domain), region::Inborn::NEW)
    }

    pub fn hash<T: hash::Hash + ?Sized>(&self, input: &T) -> u64 {
        let mut state = self.0.start::<1, 3>();
        input.hash(&mut state);
        state.finish()
    }

    pub fn bytes(&self, input: &[u8]) -> u64 {
        self.0.start::<1, 3>().hash(input)
    }
}

impl hash::BuildHasher for Salt {
    type Hasher = Sip<1, 3>;

    fn build_hasher(&self) -> Self::Hasher {
        self.0.start()
    }
}

/// numbers that cannot be guessed from others of them
pub struct Root(Key, region::Inborn);

impl Root {
    pub fn from_seed(seed: &Seed, domain: Domain) -> Self {
        Self(seed.0.derive(domain), region::Inborn::NEW)
    }

    /// the number at `at`, always the same
    pub fn word(&self, at: u64) -> u64 {
        self.0.start::<2, 4>().branch(at)
    }
}

#[derive(Clone, Eq, PartialEq)]
#[repr(transparent)]
struct Key([u64; 2]);

impl Key {
    const fn start<const C: usize, const D: usize>(&self) -> Sip<C, D> {
        let [k0, k1] = self.0;
        Sip::new([
            k0 ^ 0x736f_6d65_7073_6575,
            k1 ^ 0x646f_7261_6e64_6f6d,
            k0 ^ 0x6c79_6765_6e65_7261,
            k1 ^ 0x7465_6462_7974_6573,
        ])
    }

    fn derive(&self, domain: Domain) -> Self {
        let mut state = self.start::<2, 4>();
        state.write_u64(u64::from_ne_bytes(domain.name));
        state.write_u64(domain.instance);
        Self([state.branch(0), state.branch(1)])
    }
}

const _: () = {
    assert!(size_of::<Seed>() == 2 * size_of::<u64>());
    assert!(size_of::<Salt>() == size_of::<Seed>());
    assert!(size_of::<Root>() == size_of::<Seed>());
    assert!(size_of::<Sip<1, 3>>() == size_of::<(usize, [u64; 5])>());
    assert!(size_of::<Domain>() == 2 * size_of::<u64>());
};
