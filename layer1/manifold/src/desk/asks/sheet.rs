use crate::desk::{self, asks};
use dope::queue;
use o3::data::line;
use std::{marker, mem};

/// the bytes of a question that no lane has taken yet
pub(crate) struct Text<'d> {
    pub(crate) leaf: Option<line::Key<asks::Leaf<'d>>>,
    from: u32,
    pub(crate) len: u32,
}

impl Text<'_> {
    pub(crate) const BLANK: Self = Self {
        leaf: None,
        from: 0,
        len: 0,
    };

    pub(crate) const fn is_empty(&self) -> bool {
        self.len == 0
    }
}

/// pages of question bytes, repacked when most of them are waste
pub(crate) struct Sheet<'d, U> {
    /// the page being written, and its end
    pub(crate) page: asks::Leaf<'d>,
    pub(crate) end: u32,
    /// the row of `page` once it is full
    pub(crate) at: line::Key<asks::Leaf<'d>>,
    pub(crate) pile: asks::Pile<'d>,
    /// full pages before the next try to repack
    most: u32,
    pool: marker::PhantomData<U>,
}

impl<'d, U: desk::Pool> Sheet<'d, U> {
    /// two notes of the longest kind
    pub(crate) const SIZE: usize = 2 * U::UP;
    /// full pages that never cause a repack
    const LEAST: u32 = 8;

    pub(crate) fn new() -> Self {
        let mut pile = asks::Pile::new();
        let bytes = asks::Bytes::Own(vec![0; Self::SIZE].into_boxed_slice());
        Self {
            page: asks::Leaf { bytes, live: 0 },
            end: 0,
            at: pile.put(asks::Leaf::default()),
            pile,
            most: Self::LEAST,
            pool: marker::PhantomData,
        }
    }

    /// room for one more note
    pub(crate) fn space(&mut self) -> &mut [u8] {
        &mut self.page.bytes[self.end as usize..][..U::UP]
    }

    /// keeps the first `len` bytes of `space`
    pub(crate) const fn keep(&mut self, len: u32) -> Text<'d> {
        if len == 0 {
            return Text::BLANK;
        }
        let from = self.end;
        self.end += len;
        self.page.live += 1;
        Text {
            leaf: Some(self.at),
            from,
            len,
        }
    }

    pub(crate) fn bytes(&self, text: &Text<'d>) -> &[u8] {
        let bytes = match text.leaf {
            None => return &[],
            Some(at) if at == self.at => &self.page.bytes,
            Some(at) => &self.pile.full[at].bytes,
        };
        &bytes[text.from as usize..][..text.len as usize]
    }

    pub(crate) fn taken(&mut self, text: &mut Text<'d>, count: usize) {
        if count < text.len as usize {
            text.from += count as u32;
            text.len -= count as u32;
        } else {
            self.free(text);
        }
    }

    /// gives up the bytes of a question
    pub(crate) fn free(&mut self, text: &mut Text<'d>) {
        text.len = 0;
        let Some(at) = text.leaf.take() else { return };
        if at != self.at {
            return self.pile.leave(at);
        }
        self.page.live -= 1;
        if self.page.live == 0 {
            self.end = 0;
        }
    }

    /// starts the next page
    #[cold]
    pub(crate) fn turn(&mut self, places: &mut line::Rows<asks::Place<'d, U>, 1>) {
        if self.pile.held >= self.most {
            self.pack(places);
        }
        if self.end as usize > U::UP {
            self.next();
        }
    }

    fn next(&mut self) {
        let bytes = self.pile.blank(Self::SIZE);
        let full = mem::replace(&mut self.page, asks::Leaf { bytes, live: 0 });
        self.pile.full[self.at] = full;
        self.pile.held += 1;
        self.at = self.pile.put(asks::Leaf::default());
        self.end = 0;
    }

    /// moves what still waits into fresh pages, if that saves half of them
    fn pack(&mut self, places: &mut line::Rows<asks::Place<'d, U>, 1>) {
        use std::mem::take;
        let waits: usize = places.iter().map(|(_at, place)| place.size()).sum();
        if 2 * waits >= self.pile.held as usize * Self::SIZE {
            self.most = 2 * self.pile.held;
            return;
        }
        let mut old = mem::replace(self, Self::new());
        self.pile.growth = old.pile.growth;
        for (_, place) in places.iter_mut() {
            let Some(at) = place.text.leaf else { continue };
            if place.is_fed() {
                let leaf = take(&mut old.pile.full[at]);
                place.text.leaf = Some(self.pile.put(leaf));
                self.pile.held += 1;
                continue;
            }
            let bytes = old.bytes(&place.text);
            if self.end as usize > U::UP {
                self.next();
            }
            self.space()[..bytes.len()].copy_from_slice(bytes);
            place.text = self.keep(place.text.len);
        }
        self.most = Self::LEAST.max(2 * self.pile.held);
        let pages = old.pile.full.iter_mut().map(|(_at, leaf)| &mut leaf.bytes);
        let mut pages = pages
            .chain(&mut old.pile.spare)
            .chain([&mut old.page.bytes]);
        if let Some(lent) = pages.find(|bytes| matches!(bytes, asks::Bytes::Lent(_))) {
            self.pile.spare.push(take(lent));
        }
    }

    /// a page of its own for a question that is written in pieces
    pub(crate) fn room<'a>(
        &'a mut self,
        text: &'a mut Text<'d>,
        is_fed: bool,
    ) -> (&'a mut [u8], &'a mut u32) {
        let at = match text.leaf {
            Some(at) if is_fed => at,
            _ => {
                let mut bytes = self.pile.blank(Self::SIZE);
                let len = text.len;
                bytes[..len as usize].copy_from_slice(self.bytes(text));
                self.free(text);
                let at = self.pile.put(asks::Leaf { bytes, live: 1 });
                self.pile.held += 1;
                *text = Text {
                    leaf: Some(at),
                    from: 0,
                    len,
                };
                at
            }
        };
        let bytes = &mut self.pile.full[at].bytes[text.from as usize..U::UP];
        (bytes, &mut text.len)
    }

    /// puts the bytes of a question into the page it is sent with
    pub(crate) fn land(&mut self, text: &Text<'d>, page: &mut queue::Page<'d>) {
        let is_here = text.leaf == Some(self.at);
        let leaf = match text.leaf {
            Some(at) if !is_here => &mut self.pile.full[at],
            _ => &mut self.page,
        };
        if let asks::Bytes::Lent(bytes) = &mut leaf.bytes
            && leaf.live == 1
            && !text.is_empty()
        {
            page.swap(bytes);
            page.mark(text.from as usize..(text.from + text.len) as usize);
            return;
        }
        page.restart(0);
        let bytes = self.bytes(text);
        if page.push(bytes).is_err() {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("note of {}", bytes.len()))
        }
        // write on the disk's page again as soon as it is free
        if self.page.live == u32::from(is_here) {
            let mut pages = self.pile.spare.iter_mut();
            if let Some(lent) = pages.find(|bytes| matches!(bytes, asks::Bytes::Lent(_))) {
                use std::mem::swap;
                swap(lent, &mut self.page.bytes);
            }
        }
    }
}
