#[derive(Default)]
pub struct Setup {
    bits: u32,
}

impl Setup {
    pub const fn new() -> Self {
        Self { bits: 0 }
    }

    pub const fn bits(&mut self, count: u32) -> u32 {
        let first = self.bits;
        self.bits += count;
        first
    }
}
