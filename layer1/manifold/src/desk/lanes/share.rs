use o3::proof::outcome;

/// questions that a lane may take in one turn
pub(crate) struct Share {
    /// with a waiting question and a free order for each
    sure: u32,
    /// the part without a free order
    rest: u32,
}

/// proof of a waiting question and a free order
#[must_use]
pub(crate) struct Sure(());

impl Share {
    pub(crate) const NONE: Self = Self::new(0, 0);

    pub(crate) const fn new(left: u32, free: u32) -> Self {
        let sure = if left < free { left } else { free };
        Self {
            sure,
            rest: left - sure,
        }
    }

    pub(crate) const fn take(&mut self) -> Result<Sure, outcome::Dry> {
        if self.sure == 0 {
            return Err(outcome::Dry);
        }
        self.sure -= 1;
        Ok(Sure(()))
    }

    /// splits the rest again by the orders that are free now
    pub(crate) const fn renew(&mut self, free: u32) {
        *self = Self::new(self.sure + self.rest, free);
    }
}

impl Sure {
    /// for a lane that takes one question at a time
    pub(crate) const fn one(free: u32) -> Result<Self, outcome::Dry> {
        if free == 0 {
            Err(outcome::Dry)
        } else {
            Ok(Self(()))
        }
    }
}
