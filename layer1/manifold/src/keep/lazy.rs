use crate::{io, keep};

/// a work made on first use, its box taken from and returned to the host's `Stock`
pub struct Lazy<T> {
    own: Option<Box<T>>,
    bits: u32,
}

impl<T> Lazy<T> {
    #[inline(never)]
    fn give<'d, H: keep::Lent<Box<T>>>(mut own: Box<T>, host: &mut H)
    where
        T: keep::Keep<'d, H>,
    {
        own.quit(host);
        if let Some(own) = host.stock().give(own) {
            (*own).free(host);
        }
    }

    pub fn lend<'d, H: keep::Lent<Box<T>>>(&mut self, host: &mut H) -> &mut T
    where
        T: keep::Keep<'d, H>,
    {
        self.own.get_or_insert_with(|| {
            let mut setup = keep::Setup::new();
            setup.bits(self.bits);
            if let Some(mut own) = host.stock().free.pop() {
                own.number(&mut setup);
                own
            } else {
                Box::new(T::make(host, &mut setup))
            }
        })
    }

    pub fn get(&mut self) -> Option<&mut T> {
        self.own.as_deref_mut()
    }
}

impl<'d, H: keep::Lent<Box<T>>, T: keep::Keep<'d, H>> keep::Kept<'d, H> for Lazy<T> {
    const BITS: u32 = T::BITS;

    fn reserve(host: &mut H, count: u32) {
        T::reserve(host, count);
    }

    fn make(_: &mut H, setup: &mut keep::Setup) -> Self {
        let bits = setup.bits(T::BITS);
        Self { own: None, bits }
    }

    fn number(&mut self, setup: &mut keep::Setup) {
        self.bits = setup.bits(T::BITS);
        if let Some(own) = &mut self.own {
            let mut setup = keep::Setup::new();
            setup.bits(self.bits);
            own.number(&mut setup);
        }
    }

    #[inline(always)]
    fn quit(&mut self, host: &mut H) {
        if let Some(own) = self.own.take() {
            Self::give(own, host);
        }
    }

    #[inline(always)]
    fn settle(&mut self, host: &mut H, seen: &io::Seen<'_, 'd>) {
        if let Some(own) = &mut self.own {
            own.settle(host, seen);
        }
    }

    fn rung(&mut self, bit: Option<u32>, host: &mut H) {
        if let Some(own) = &mut self.own {
            own.rung(bit, host);
        }
    }
}
