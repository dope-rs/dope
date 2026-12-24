use crate::io;
use dope::queue;
use o3::data::bytes;

/// the longest send that a seat has paid for: a TLS record, with an alert and a new key behind it
pub(crate) const PIECE: usize = (16 << 10) + 96;

pub(crate) enum Fin {
    Open,
    Asked,
    Sent(queue::Flight<queue::Shut>),
    Done,
}

impl Fin {
    pub(crate) fn send<'d, F: queue::Field>(
        &mut self,
        slot: queue::Slot<'d>,
        row: u32,
        slots: queue::Slots<'_, 'd, queue::One>,
    ) {
        if matches!(self, Self::Asked) {
            *self = Self::Sent(slots.ask::<queue::Shut, F>(slot, row).0);
        }
    }

    pub(crate) fn take(&mut self) -> Option<queue::Flight<queue::Shut>> {
        use std::mem::replace;
        match replace(self, Self::Open) {
            Self::Sent(flight) => Some(flight),
            _ => None,
        }
    }

    pub(crate) fn land(&mut self) {
        if !matches!(self, Self::Sent(_)) {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("early shutdown"))
        }
        *self = Self::Done;
    }
}

/// what earlier turns left in front of the free bytes
pub(crate) trait Past {
    fn is_busy(&self) -> bool;
    fn fin(&mut self) -> &mut Fin;
    /// with the length written before this turn
    fn out(&mut self) -> (queue::Space<'_>, u32);
    /// whether `out` is a piece of the page, and `whole` all of it
    const PIECE: bool = false;
    fn whole(&mut self) -> queue::Space<'_> {
        self.out().0
    }
}

/// what an answer is beside one piece of a page
pub(crate) enum More<L> {
    /// the page may be longer
    Page,
    /// a body behind it
    Load(bytes::Rest<L>),
}

impl<L> More<L> {
    pub(crate) fn load(self) -> Option<bytes::Rest<L>> {
        match self {
            Self::Load(rest) => Some(rest),
            Self::Page => None,
        }
    }
}

/// nothing is left: the connection was at rest
pub(crate) struct Fresh<'w, 'd, F, L> {
    pub(crate) fin: Fin,
    pub(crate) berth: queue::Berth<'w, 'd, F, L>,
}

pub(crate) struct Held<'a> {
    pub(crate) busy: bool,
    pub(crate) from: u32,
    pub(crate) fin: &'a mut Fin,
    pub(crate) out: queue::Space<'a>,
}

pub(crate) struct Tcp<L, B> {
    pub(crate) past: B,
    pub(crate) more: Option<More<L>>,
}

impl<L, B> Tcp<L, B> {
    pub(crate) const fn new(past: B) -> Self {
        Self { past, more: None }
    }
}

impl<F: queue::Size, L> Past for Fresh<'_, '_, F, L> {
    fn is_busy(&self) -> bool {
        false
    }

    fn fin(&mut self) -> &mut Fin {
        &mut self.fin
    }

    #[inline(always)]
    fn out(&mut self) -> (queue::Space<'_>, u32) {
        (self.berth.front::<PIECE>(), 0)
    }

    const PIECE: bool = true;

    fn whole(&mut self) -> queue::Space<'_> {
        self.berth.space()
    }
}

impl Past for Held<'_> {
    fn is_busy(&self) -> bool {
        self.busy
    }

    fn fin(&mut self) -> &mut Fin {
        self.fin
    }

    #[inline(always)]
    fn out(&mut self) -> (queue::Space<'_>, u32) {
        (self.out.lend(), self.from)
    }
}

impl<L, B: Past> Tcp<L, B> {
    const fn has_load(&self) -> bool {
        matches!(self.more, Some(More::Load(_)))
    }

    /// the free bytes of a page that is wide, or closed
    #[cold]
    fn beyond(&mut self) -> queue::Space<'_> {
        let is_wide = matches!(self.past.fin(), Fin::Open) && matches!(self.more, Some(More::Page));
        let page = self.past.whole();
        if is_wide { page } else { page.most(0) }
    }
}

impl<'w, L: AsRef<[u8]> + Clone, B: Past> io::Out<'w, L> for Tcp<L, B> {
    #[inline]
    fn space(&mut self) -> queue::Space<'_> {
        if matches!(self.past.fin(), Fin::Open) && self.more.is_none() {
            return self.past.out().0;
        }
        self.beyond()
    }

    #[cold]
    fn widen(&mut self, seen: &io::Seen<'_, '_>) -> Result<(), queue::Full> {
        let is_open = matches!(self.past.fin(), Fin::Open) && self.more.is_none();
        if !B::PIECE || !is_open {
            return Err(queue::Full);
        }
        let page = self.past.whole();
        let size = page.count() as usize + page.spare();
        let most = seen.owner().room(size);
        if size <= PIECE || most < size {
            return Err(queue::Full);
        }
        self.more = Some(More::Page);
        Ok(())
    }

    #[inline(always)]
    fn near(&mut self, _: usize) -> queue::Space<'_> {
        self.space()
    }

    fn send(&mut self, mut text: io::Text<'_, 'w, L>) -> Result<(), io::Step> {
        let io::Text::Load(rest) = text else {
            let said = text.copy(self.space());
            return said.map_err(|_full| self.tide().full());
        };
        let left = rest.as_ref().len();
        if left == 0 {
            return Ok(());
        }
        if !matches!(self.past.fin(), Fin::Open) {
            return Err(io::Step::Stuck);
        }
        if self.past.is_busy() || self.has_load() {
            return Err(io::Step::Room);
        }
        self.more = Some(More::Load(rest.clone()));
        rest.take(left);
        Ok(())
    }

    fn frame<const HEAD: usize>(
        &mut self,
        rest: &mut bytes::Rest<L>,
        most: usize,
    ) -> Result<(&mut [u8; HEAD], usize), queue::Full> {
        io::Text::Load(rest).frame(self.space(), most)
    }

    fn tide(&mut self) -> io::Tide {
        if !matches!(self.past.fin(), Fin::Open) {
            return io::Tide::Shut;
        }
        let is_busy = self.has_load() || self.past.is_busy();
        let (out, from) = self.past.out();
        if is_busy || out.count() != from {
            io::Tide::Busy
        } else {
            io::Tide::Clear
        }
    }

    fn fin(&mut self) {
        if let fin @ Fin::Open = self.past.fin() {
            *fin = Fin::Asked;
        }
    }
}
