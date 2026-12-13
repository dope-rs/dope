use std::{
    array,
    cell::Cell,
    mem::MaybeUninit,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use dope_core::{Errno, dope_sys::engine::Inputs, executor::drive::clock};
use dope_runtime::civil;
use o3::base::{
    marker::ThreadBound,
    time::{Nanos, Shift, Unix},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Worker {
    First,
    Second,
}

#[derive(Debug, Eq, PartialEq)]
pub enum Error {
    Civil(Shift),
    Monotonic(clock::Range),
}

struct Entropy {
    key: u64,
    sequence: Cell<u64>,
}

pub struct World {
    sample: Cell<(Unix<Nanos>, Instant)>,
    entropy: [Entropy; 2],
    ties: u64,
    _thread: ThreadBound,
}

#[derive(Clone, Copy)]
pub struct Lane<'w> {
    world: &'w World,
    worker: Worker,
}

impl World {
    pub fn new(seed: u64, origin: Instant) -> Self {
        const VERSION: u64 = 1;
        const ENTROPY: u64 = 8;
        const TIES: u64 = 9;
        let root = mix(mix(VERSION) ^ seed);
        let domain = mix(root ^ ENTROPY);
        Self {
            sample: Cell::new((Unix::new(1_700_000_000_000_000_000), origin)),
            entropy: array::from_fn(|worker| Entropy {
                key: mix(mix(domain ^ worker as u64)),
                sequence: Cell::new(0),
            }),
            ties: mix(mix(mix(root ^ TIES))),
            _thread: ThreadBound::NEW,
        }
    }

    pub fn lane(&self, worker: Worker) -> Lane<'_> {
        Lane {
            world: self,
            worker,
        }
    }

    pub fn choose(&self, step: u64, ready: [bool; 3]) -> Option<usize> {
        let mut actors = ready
            .into_iter()
            .enumerate()
            .filter_map(|(id, on)| on.then_some(id));
        let first = actors.next()?;
        let Some(second) = actors.next() else {
            return Some(first);
        };
        let key = mix(self.ties ^ step);
        let draw = mix(key);
        if actors.next().is_none() {
            return Some(if draw & 1 == 0 { first } else { second });
        }
        let rank = if draw == u64::MAX { mix(key ^ 1) } else { draw };
        Some((rank % 3) as usize)
    }

    pub fn try_advance(&self, delta: Duration) -> Result<(), Error> {
        let (epoch, now) = self.sample.get();
        let epoch = epoch.try_add(delta).map_err(Error::Civil)?;
        let now = clock::Range::try_add(now, delta).map_err(Error::Monotonic)?;
        self.sample.set((epoch, now));
        Ok(())
    }
}

impl Lane<'_> {
    pub fn worker(self) -> Worker {
        self.worker
    }
}

impl Inputs for Lane<'_> {
    fn now(self) -> Instant {
        self.world.sample.get().1
    }

    fn civil(self) -> SystemTime {
        UNIX_EPOCH + Duration::from_nanos(self.world.sample.get().0.ticks())
    }

    fn fill<const N: usize>(self, dst: &mut MaybeUninit<[u8; N]>) -> Result<&mut [u8; N], Errno> {
        const { assert!(N <= 256) };
        let stream = &self.world.entropy[self.worker as usize];
        let sequence = stream.sequence.get();
        stream
            .sequence
            .set(sequence.checked_add(1).ok_or(Errno::NO_BUFFER_SPACE)?);
        let draw = mix(stream.key ^ sequence);
        let mut word = [0; 8];
        Ok(dst.write(array::from_fn(|index| {
            if index.is_multiple_of(8) {
                word = mix(draw ^ (index / 8) as u64).to_le_bytes();
            }
            word[index % 8]
        })))
    }
}

impl civil::Source for Lane<'_> {
    fn read(&self) -> Result<Unix<Nanos>, civil::Error> {
        Ok(self.world.sample.get().0)
    }

    fn sample(&self) -> Result<(Unix<Nanos>, Instant), civil::Error> {
        Ok(self.world.sample.get())
    }
}

fn mix(value: u64) -> u64 {
    let value = value.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    let value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    value ^ (value >> 31)
}
