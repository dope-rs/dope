/// a repeatable random generator
pub struct Dice(pub u64);

impl Dice {
    pub const fn word(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    pub const fn roll(&mut self, below: usize) -> usize {
        (self.word() >> 11) as usize % below
    }

    pub const fn is_hit(&mut self, percent: usize) -> bool {
        self.roll(100) < percent
    }

    pub fn pick<T: Copy>(&mut self, of: &[T]) -> T {
        of[self.roll(of.len())]
    }
}
