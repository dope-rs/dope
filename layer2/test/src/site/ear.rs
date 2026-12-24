use dope::wake;

/// reads a bell in a test
#[derive(Clone, Copy)]
pub struct Ear<'a>(pub &'a wake::Bell);

impl Ear<'_> {
    pub fn is_rung(self, at: impl Into<wake::At>) -> bool {
        let row = at.into().rows(0);
        let rings = self.0.within(row, 0..1).is_ok();
        if rings {
            self.0.again(row, 0);
        }
        rings
    }

    pub fn hush(self, at: impl Into<wake::At>) {
        self.0.clear(at.into().rows(0), 0);
    }
}
