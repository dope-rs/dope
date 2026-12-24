use crate::desk::lanes;

/// the lanes of a crowd by state and owner
#[derive(Clone, Copy)]
pub(crate) struct Count {
    pub(crate) dialing: Hands,
    pub(crate) live: Hands,
}

#[derive(Clone, Copy)]
pub(crate) struct Hands {
    free: u32,
    kept: u32,
}

impl Hands {
    const NONE: Self = Self { free: 0, kept: 0 };

    pub(crate) const fn sum(self) -> u32 {
        self.free + self.kept
    }
}

impl Count {
    pub(crate) const NONE: Self = Self {
        dialing: Hands::NONE,
        live: Hands::NONE,
    };

    pub(crate) const fn sum(&self) -> u32 {
        self.dialing.sum() + self.live.sum()
    }

    pub(crate) const fn free(&self) -> u32 {
        self.dialing.free + self.live.free
    }

    const fn at(&mut self, life: lanes::Life, is_kept: bool) -> Option<&mut u32> {
        let hands = match life {
            lanes::Life::Dial => &mut self.dialing,
            lanes::Life::Up => &mut self.live,
            lanes::Life::Free | lanes::Life::Last | lanes::Life::Gone => return None,
        };
        Some(if is_kept {
            &mut hands.kept
        } else {
            &mut hands.free
        })
    }

    pub(crate) fn enter(&mut self, life: lanes::Life, is_kept: bool) {
        if let Some(count) = self.at(life, is_kept) {
            *count += 1;
        }
    }

    pub(crate) fn leave(&mut self, life: lanes::Life, is_kept: bool) {
        if let Some(count) = self.at(life, is_kept) {
            let Some(rest) = count.checked_sub(1) else {
                use dope_sys::kernel::raw::Native;
                Native::invalid(format_args!("a lane that nobody counted"))
            };
            *count = rest;
        }
    }
}
