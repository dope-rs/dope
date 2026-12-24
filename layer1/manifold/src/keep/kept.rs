use crate::keep;

pub trait Kept<'d, H>: Sized {
    const BITS: u32 = 0;

    fn reserve(_: &mut H, _: u32) {}
    fn make(host: &mut H, setup: &mut keep::Setup) -> Self;
    fn number(&mut self, _: &mut keep::Setup) {}
    fn quit(&mut self, host: &mut H);
    fn settle(&mut self, _: &mut H, _: &mut u64) {}
    fn rung(&mut self, _: Option<u32>, _: &mut H, _: &mut u64) {}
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
    fn settle(&mut self, host: &mut H, growth: &mut u64) {
        self.0.settle(host, growth);
        self.1.settle(host, growth);
    }

    fn rung(&mut self, bit: Option<u32>, host: &mut H, growth: &mut u64) {
        match bit {
            Some(n) if n < A::BITS => self.0.rung(bit, host, growth),
            Some(n) => self.1.rung(Some(n - A::BITS), host, growth),
            None => {
                self.0.rung(None, host, growth);
                self.1.rung(None, host, growth);
            }
        }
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
    fn settle(&mut self, host: &mut H, growth: &mut u64) {
        for part in self {
            part.settle(host, growth);
        }
    }

    fn rung(&mut self, bit: Option<u32>, host: &mut H, growth: &mut u64) {
        if let Some(n) = bit {
            self[(n / A::BITS) as usize].rung(Some(n % A::BITS), host, growth);
        } else {
            for part in self {
                part.rung(None, host, growth);
            }
        }
    }
}
