use crate::{io, keep};

pub trait Kept<'d, H>: Sized {
    const BITS: u32 = 0;

    fn reserve(_: &mut H, _: u32) {}
    fn make(host: &mut H, setup: &mut keep::Setup) -> Self;
    fn number(&mut self, _: &mut keep::Setup) {}
    fn quit(&mut self, host: &mut H);
    /// the end of a turn: what the work holds beyond its row is owed now
    fn settle(&mut self, _: &mut H, _: &io::Seen<'_, 'd>) {}
    fn rung(&mut self, _: Option<u32>, _: &mut H) {}
    /// after `quit`: gives back what it has from the host
    fn free(self, _: &mut H) {}
}

impl<H> Kept<'_, H> for () {
    fn make(_: &mut H, _: &mut keep::Setup) -> Self {}

    fn quit(&mut self, _: &mut H) {}
}

impl<H, T> Kept<'_, H> for Option<T> {
    fn make(_: &mut H, _: &mut keep::Setup) -> Self {
        None
    }

    #[inline(always)]
    fn quit(&mut self, _: &mut H) {
        if self.is_some() {
            *self = None;
        }
    }
}

impl<'d, H, A: keep::Keep<'d, H>, B: keep::Keep<'d, H>> Kept<'d, H> for (A, B) {
    const BITS: u32 = A::BITS + B::BITS;

    fn reserve(host: &mut H, count: u32) {
        A::reserve(host, count);
        B::reserve(host, count);
    }

    fn make(host: &mut H, setup: &mut keep::Setup) -> Self {
        (A::make(host, setup), B::make(host, setup))
    }

    fn number(&mut self, setup: &mut keep::Setup) {
        self.0.number(setup);
        self.1.number(setup);
    }

    #[inline(always)]
    fn quit(&mut self, host: &mut H) {
        self.0.quit(host);
        self.1.quit(host);
    }

    #[inline(always)]
    fn settle(&mut self, host: &mut H, seen: &io::Seen<'_, 'd>) {
        self.0.settle(host, seen);
        self.1.settle(host, seen);
    }

    fn rung(&mut self, bit: Option<u32>, host: &mut H) {
        match bit {
            Some(n) if n < A::BITS => self.0.rung(bit, host),
            Some(n) => self.1.rung(Some(n - A::BITS), host),
            None => {
                self.0.rung(None, host);
                self.1.rung(None, host);
            }
        }
    }

    fn free(self, host: &mut H) {
        self.0.free(host);
        self.1.free(host);
    }
}

impl<'d, H, A: keep::Keep<'d, H>, const N: usize> Kept<'d, H> for [A; N] {
    const BITS: u32 = A::BITS * N as u32;

    fn reserve(host: &mut H, count: u32) {
        A::reserve(host, count * N as u32);
    }

    fn make(host: &mut H, setup: &mut keep::Setup) -> Self {
        use std::array::from_fn;
        from_fn(|_at| A::make(host, setup))
    }

    fn number(&mut self, setup: &mut keep::Setup) {
        for part in self {
            part.number(setup);
        }
    }

    #[inline(always)]
    fn quit(&mut self, host: &mut H) {
        for part in self {
            part.quit(host);
        }
    }

    #[inline(always)]
    fn settle(&mut self, host: &mut H, seen: &io::Seen<'_, 'd>) {
        for part in self {
            part.settle(host, seen);
        }
    }

    fn rung(&mut self, bit: Option<u32>, host: &mut H) {
        if let Some(n) = bit {
            self[(n / A::BITS) as usize].rung(Some(n % A::BITS), host);
        } else {
            for part in self {
                part.rung(None, host);
            }
        }
    }

    fn free(self, host: &mut H) {
        for part in self {
            part.free(host);
        }
    }
}
