use crate::path;

/// congestion window and pacing, in nanoseconds (RFC 9002, 7)
#[derive(Clone, Debug)]
pub(crate) struct Pace {
    pub(crate) trip: path::Trip,
    rate: Rate,
    ssthresh: u32,
    fly: u32,
    pub(crate) full: u64,
    recovery: Option<u64>,
    run: u64,
    /// bytes that the peer has acknowledged since somebody asked
    pub(crate) took: u32,
}

#[derive(Clone, Debug)]
struct Rate {
    size: u16,
    window: u32,
    at: u64,
    bank: u64,
}

impl Rate {
    fn most(&self, trip: &path::Trip) -> u64 {
        (trip.cost(self.size) * 10).max(u64::from(self.window) * 2_000_000)
    }

    fn fill(&mut self, trip: &path::Trip, now: u64) {
        if now <= self.at && self.bank != u64::MAX {
            return;
        }
        let add = now.saturating_sub(self.at);
        let add = add.saturating_mul(self.window.into());
        self.bank = self.bank.saturating_add(add).min(self.most(trip));
        self.at = self.at.max(now);
    }
}

impl Pace {
    pub(crate) const fn new(size: u16) -> Self {
        let bytes = size as u32;
        let window = if bytes <= 1472 {
            bytes * 10
        } else if bytes <= 7360 {
            14_720
        } else {
            bytes * 2
        };
        Self {
            trip: path::Trip::NEW,
            rate: Rate {
                size,
                window,
                at: 0,
                bank: 0,
            },
            ssthresh: u32::MAX,
            fly: 0,
            full: 0,
            recovery: None,
            run: 0,
            took: 0,
        }
    }

    pub(crate) fn resize(&mut self, size: u16) {
        let rate = &mut self.rate;
        rate.size = size;
        rate.window = rate.window.max(2 * u32::from(size));
    }

    pub(crate) fn sample(&mut self, sent: u64, now: u64, delay: u64) {
        let last = ((now - sent) / 1000).clamp(1, u64::from(u32::MAX));
        let rate = &mut self.rate;
        let old = u64::from(self.trip.smooth);
        if old != 0 {
            rate.fill(&self.trip, now);
        }
        self.trip.hear(last as u32, delay, now);
        let smooth = u64::from(self.trip.smooth);
        if old == 0 {
            rate.at = now;
            rate.bank = u64::MAX;
        } else if old != smooth {
            let (part, rest) = (rate.bank / old, rate.bank % old);
            rate.bank = part
                .saturating_mul(smooth)
                .saturating_add(rest * smooth / old);
        }
    }

    pub(crate) fn acked<T>(&mut self, sent: &path::Sent<T>) {
        if sent.size == 0 {
            return;
        }
        self.gone(sent.size);
        self.took = self.took.saturating_add(sent.size.into());
        if sent.number < self.full && self.recovery < Some(sent.at) {
            let rate = &mut self.rate;
            let bytes = u32::from(sent.size);
            let grow = if rate.window < self.ssthresh {
                bytes
            } else {
                (u32::from(rate.size) * bytes / rate.window).max(1)
            };
            rate.window = (rate.window + grow).min(32 << 20);
        }
    }

    pub(crate) fn late(&self, now: u64) -> u64 {
        now.saturating_sub(self.trip.loss())
    }

    pub(crate) fn lost<T>(&mut self, sent: &path::Sent<T>, now: u64) {
        if sent.size == 0 {
            return;
        }
        self.gone(sent.size);
        if sent.fresh {
            self.run = sent.at;
        }
        let black = self.run > self.trip.first
            && sent.at.saturating_sub(self.run) > 3 * self.trip.base(true);
        let rate = &mut self.rate;
        let floor = 2 * u32::from(rate.size);
        if self.recovery < Some(sent.at) {
            rate.fill(&self.trip, now);
            self.recovery = Some(now);
            self.ssthresh = rate.window / 2;
            rate.window = self.ssthresh.max(floor);
        } else if !black {
            return;
        }
        if black {
            rate.window = floor;
            self.trip.least = u32::MAX;
        }
    }

    pub(crate) const fn gone(&mut self, size: u16) {
        self.fly -= size as u32;
    }

    pub(crate) const fn clear(&mut self) {
        self.fly = 0;
    }

    pub(crate) fn admit(&mut self, size: u16, count: u32, now: u64) -> Result<(), path::Wait> {
        let rate = &mut self.rate;
        if self.fly + count * u32::from(size) > rate.window {
            return Err(path::Wait::Window);
        }
        if self.trip.smooth != 0 {
            rate.fill(&self.trip, now);
            let need = self.trip.cost(size) * u64::from(count);
            if need > rate.bank {
                let need = need.min(rate.most(&self.trip));
                let wait = need.saturating_sub(rate.bank);
                if wait != 0 {
                    let wait = wait.div_ceil(rate.window.into());
                    return Err(path::Wait::Until(rate.at.saturating_add(wait)));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn left(&mut self, size: u16, asks: bool) {
        if asks {
            self.fly += u32::from(size);
        }
        self.rate.bank = self.rate.bank.saturating_sub(self.trip.cost(size));
    }

    pub(crate) fn burst(&self) -> u32 {
        use dope::queue::Packets;
        let part = (self.trip.least / 1000).max(3);
        ((self.rate.window / part).min(Packets::MOST) / u32::from(self.rate.size)).max(1)
    }
}
