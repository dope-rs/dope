/// a connection ID we issue: worker number, then a random word
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Id {
    worker: u32,
    random: u64,
}

impl Id {
    pub(crate) const SIZE: usize = 12;

    pub(crate) const fn new(worker: u32, random: u64) -> Self {
        Self { worker, random }
    }

    pub(crate) const fn worker(self) -> u32 {
        self.worker
    }

    pub(crate) const fn read(bytes: &[u8; Self::SIZE]) -> Self {
        let [a, b, c, d, random @ ..] = *bytes;
        Self {
            worker: u32::from_be_bytes([a, b, c, d]),
            random: u64::from_be_bytes(random),
        }
    }

    pub(crate) fn bytes(self) -> [u8; Self::SIZE] {
        let mut bytes = [0; Self::SIZE];
        bytes[..4].copy_from_slice(&self.worker.to_be_bytes());
        bytes[4..].copy_from_slice(&self.random.to_be_bytes());
        bytes
    }

    pub(crate) const fn random(self) -> u64 {
        self.random
    }
}
