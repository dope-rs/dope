use crate::Regions;
use crate::driver::schedule::clock;

/// Read-only progress authority for one exact driver turn.
#[derive(Clone, Copy)]
#[must_use]
pub struct Progress<'region, 'turn, 'd> {
    region: &'region Regions<'d>,
    clock: clock::Clock<'turn, 'd>,
}

impl<'region, 'turn, 'd> Progress<'region, 'turn, 'd> {
    pub const fn new(region: &'region Regions<'d>, clock: clock::Clock<'turn, 'd>) -> Self {
        Self { region, clock }
    }

    pub const fn regions(self) -> &'region Regions<'d> {
        self.region
    }

    pub const fn clock(self) -> clock::Clock<'turn, 'd> {
        self.clock
    }
}

const _: () = {
    assert!(std::mem::size_of::<Progress<'_, '_, '_>>() == 2 * std::mem::size_of::<usize>());
    assert!(std::mem::align_of::<Progress<'_, '_, '_>>() == std::mem::align_of::<usize>());
};
