use dope::timer;

/// state of the path MTU search
#[derive(Debug)]
enum Probe {
    Earn(u16, u16),
    Ready(u16),
    Sent(u16),
    Rest(timer::Due),
}

/// packet size and path MTU discovery (RFC 9000, 14.3)
#[derive(Debug)]
pub(crate) struct Width {
    most: u16,
    low: u16,
    high: u16,
    probe: Probe,
    tries: u8,
    losses: u8,
}

impl Width {
    pub(crate) const LEAST: u16 = 1200;
    pub(crate) const MOST: u16 = 8952;
    const WIRE: u16 = 1452;
    const SHARE: u32 = 100;

    pub(crate) const fn new(most: u16) -> Self {
        let first = if most < Self::WIRE { most } else { Self::WIRE };
        Self {
            most,
            low: Self::LEAST,
            high: most,
            probe: Probe::Ready(first),
            tries: 0,
            losses: 0,
        }
    }

    pub(crate) const fn now(&self) -> u16 {
        self.low
    }

    pub(crate) fn peer(&mut self, most: u64) {
        if most >= u64::from(self.most) {
            return;
        }
        self.most = most as u16;
        if self.high <= self.most {
            return;
        }
        self.high = self.most;
        self.low = self.low.min(self.most.max(Self::LEAST));
        match self.probe {
            Probe::Sent(size) | Probe::Ready(size) if size > self.most => {
                self.probe = Probe::Ready(self.most);
                self.tries = 0;
            }
            Probe::Earn(size, left) if size > self.most => {
                self.probe = Probe::Earn(self.most, left);
            }
            _ => {}
        }
    }

    pub(crate) fn probe(&mut self, now: timer::Tick) -> Option<u16> {
        if let Probe::Rest(due) = self.probe
            && due.is_past(now)
        {
            self.high = self.most;
            self.next(now);
        }
        let Probe::Ready(size) = self.probe else {
            return None;
        };
        if size <= self.low {
            self.probe = Probe::Rest(timer::Due::NONE);
            return None;
        }
        self.probe = Probe::Sent(size);
        Some(size)
    }

    pub(crate) fn told(&mut self, size: u16, arrived: bool, now: timer::Tick) {
        if !matches!(self.probe, Probe::Sent(sent) if sent == size) {
            return;
        }
        if arrived {
            self.low = size;
            self.losses = 0;
        } else if self.tries < 2 && size <= Self::WIRE {
            self.tries += 1;
            self.probe = Probe::Ready(size);
            return;
        } else {
            self.high = size - 1;
        }
        self.next(now);
    }

    fn next(&mut self, now: timer::Tick) {
        self.tries = 0;
        let size = if self.high < Self::WIRE.min(self.most) {
            self.low.midpoint(self.high + 1)
        } else if self.low < Self::WIRE {
            Self::WIRE.min(self.most)
        } else {
            self.most
        };
        let is_done = self.high.saturating_sub(self.low) <= 4;
        self.probe = if is_done || size <= self.low || size > self.high {
            return self.rest(now);
        } else if size <= Self::WIRE {
            Probe::Ready(size)
        } else {
            let count = (u32::from(size) * Self::SHARE).div_ceil(self.low.into());
            Probe::Earn(size, count as u16)
        };
    }

    fn rest(&mut self, now: timer::Tick) {
        use dope::timer::Span;
        self.tries = 0;
        self.probe = Probe::Rest(now.after(Span::ms(600_000 - 1)));
    }

    pub(crate) const fn heard(&mut self) {
        self.losses = 0;
        if let Probe::Earn(size, left) = &mut self.probe {
            *left -= 1;
            if *left == 0 {
                self.probe = Probe::Ready(*size);
            }
        }
    }

    pub(crate) fn is_lost(&mut self, now: timer::Tick) -> bool {
        if self.low == Self::LEAST {
            return false;
        }
        self.losses += 1;
        if self.losses < 3 {
            return false;
        }
        self.fall(now);
        true
    }

    fn fall(&mut self, now: timer::Tick) {
        self.low = Self::LEAST;
        self.losses = 0;
        self.rest(now);
    }

    /// the kernel refused this size; `true` if our packets shrink
    pub(crate) fn is_cut(&mut self, size: u16, now: timer::Tick) -> bool {
        if size > self.low {
            return false;
        }
        let is_wide = self.low > Self::LEAST;
        self.fall(now);
        is_wide
    }

    pub(crate) fn is_due(&self, now: timer::Tick) -> bool {
        match self.probe {
            Probe::Ready(size) => size > self.low,
            Probe::Earn(..) | Probe::Sent(_) => false,
            Probe::Rest(due) => due.is_past(now),
        }
    }
}
