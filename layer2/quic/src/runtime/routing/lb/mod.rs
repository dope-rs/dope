use std::num::NonZero;

use crate::runtime::{
    mux::builder::Failure,
    routing::{Direct, Routed, Sealed, Shard, Strategy},
};
use aws_lc_rs::{
    cipher::{AES_128, UnboundCipherKey},
    error::Unspecified,
};
use dope_sys::io::socket::route::selector::PrefixPlan;
use o3::alloc;
use zeroize::{Zeroize as _, Zeroizing};

mod cipher;

pub use cipher::Cipher;

pub const CID_LEN: usize = 17;
const CONFIGS: usize = 7;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Config(u8);

impl TryFrom<u8> for Config {
    type Error = u8;

    fn try_from(value: u8) -> Result<Self, u8> {
        if usize::from(value) < CONFIGS {
            Ok(Self(value))
        } else {
            Err(value)
        }
    }
}

impl Config {
    pub const fn get(self) -> u8 {
        self.0
    }
}

#[derive(Clone)]
pub struct Key {
    active: Config,
    slots: [u8; CONFIGS + 1],
    len: NonZero<u8>,
    secrets: Zeroizing<[[u8; 16]; CONFIGS]>,
}

impl Sealed for Key {}

impl Strategy for Key {
    type Bound = Routed<Direct, Cipher>;

    fn prepare(&self, shard: Shard, prefix: Option<PrefixPlan>) -> Result<Self::Bound, Failure> {
        let cipher = Cipher::try_new(self).map_err(Failure::Steering)?;
        Ok(Routed::new(shard, prefix, cipher))
    }
}

impl Key {
    pub fn new(active: Config, bytes: [u8; 16]) -> Self {
        let mut slots = [u8::MAX; CONFIGS + 1];
        slots[usize::from(active.get())] = 0;
        let mut secrets = Zeroizing::new([[0; 16]; CONFIGS]);
        secrets[0] = bytes;
        Self {
            active,
            slots,
            len: NonZero::<u8>::MIN,
            secrets,
        }
    }

    pub const fn active(&self) -> Config {
        self.active
    }

    pub fn retain(&mut self, config: Config, mut bytes: [u8; 16]) -> Result<(), Config> {
        let slot = &mut self.slots[usize::from(config.get())];
        if *slot != u8::MAX {
            bytes.zeroize();
            return Err(config);
        }
        *slot = self.len.get();
        self.secrets[usize::from(*slot)] = bytes;
        self.len = self.len.saturating_add(1);
        Ok(())
    }

    pub fn configs(&self) -> impl Iterator<Item = (Config, &[u8; 16])> {
        self.slots.iter().enumerate().filter_map(|(id, &slot)| {
            Some((Config(id as u8), self.secrets.get(usize::from(slot))?))
        })
    }

    fn unbound(&self, index: usize) -> Result<UnboundCipherKey, Error> {
        UnboundCipherKey::new(&AES_128, &self.secrets[index]).map_err(Error::Key)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Layout(alloc::Overflow),
    Allocation(alloc::Exhausted),
    Key(Unspecified),
}

impl From<alloc::Exhausted> for Error {
    fn from(error: alloc::Exhausted) -> Self {
        Self::Allocation(error)
    }
}
