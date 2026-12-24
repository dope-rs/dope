use crate::{record, record::key};
use dope::{timer, wake};
use dope_manifold::io;
use dope_sys::kernel;
use o3::{data::bytes, store::vector};

const LEAST: usize = 4 << 10;
/// lent parts start on a cipher block, bytes before that are copied
const BLOCK: usize = 16;

/// where lent text is stored
enum Source<L> {
    Load(bytes::Rest<L>),
    /// offset into the input
    Came(usize),
}

/// part of a record sealed without a copy
struct Part<L> {
    source: Source<L>,
    at: u32,
    size: u32,
}

type Lent<L> = vector::Borne<Part<L>, u32, { record::PLAIN / LEAST }, vector::Dropped>;

impl<L: Clone> From<&bytes::Rest<L>> for Source<L> {
    fn from(rest: &bytes::Rest<L>) -> Self {
        Self::Load(rest.clone())
    }
}

impl<L> From<usize> for Source<L> {
    fn from(at: usize) -> Self {
        Self::Came(at)
    }
}

impl<L> Source<L> {
    fn skip(self, count: usize) -> Self {
        match self {
            Self::Load(mut rest) => {
                rest.take(count);
                Self::Load(rest)
            }
            Self::Came(at) => Self::Came(at + count),
        }
    }
}

fn lend<L>(
    lent: &mut Lent<L>,
    (place, at): (&mut [u8], u32),
    source: impl Into<Source<L>>,
    text: &[u8],
) {
    let mut skip = place.len();
    if skip >= LEAST
        && let Ok(part) = lent.vacant()
    {
        let size = skip as u32;
        skip = at.wrapping_neg() as usize % BLOCK;
        part.insert(Part {
            source: source.into().skip(skip),
            at: at + skip as u32,
            size: size - skip as u32,
        });
    }
    place[..skip].copy_from_slice(&text[..skip]);
}

/// a record being written, and the input its turn sees
pub(crate) struct Page<L> {
    open: u32,
    pub(crate) start: u32,
    text: u32,
    lent: Lent<L>,
    is_ended: bool,
    pub(crate) is_fin: bool,
}

/// the connection as the inner protocol sees it: decrypted input, encrypted output
pub(crate) struct Go<'a, I, L> {
    pub(crate) wire: &'a mut I,
    pub(crate) key: &'a mut key::Seal,
    pub(crate) page: &'a mut Page<L>,
}

fn within<'s, B>(space: io::Space<'s, B>, key: &key::Seal, text: &'s mut u32) -> io::Space<'s, B> {
    let most = space.left().saturating_sub(record::MARGIN);
    let most = most.min(record::PLAIN);
    space.within(record::HEAD + key.lead(), text, most as u32)
}

/// the decrypted part of the input
fn opened<'s>(came: io::Input<'s>, start: &'s mut u32, open: u32) -> io::Input<'s> {
    let Some(input) = came.within(start, open) else {
        kernel::raw::Native::invalid(format_args!("opened bytes"))
    };
    input
}

impl<L: AsRef<[u8]>> Page<L> {
    pub(crate) fn new(open: usize, is_ended: bool) -> Self {
        Self {
            open: open as u32,
            start: 0,
            text: 0,
            lent: vector::Borne::blank(),
            is_ended,
            is_fin: false,
        }
    }

    pub(crate) const fn is_blank(&self) -> bool {
        self.text == 0
    }

    /// `came` must be the input this page was created for
    pub(crate) fn seal<B>(&self, key: &mut key::Seal, came: &[u8], mut space: io::Space<'_, B>) {
        let parts = self.lent.as_ref().iter().map(|part| {
            let text = match &part.source {
                Source::Load(rest) => rest.as_ref(),
                Source::Came(at) => &came[*at..],
            };
            (part.at as usize, &text[..part.size as usize])
        });
        let Ok(place) = space.cut(key.around() + self.text as usize) else {
            kernel::raw::Native::invalid(format_args!("room of a record"))
        };
        key.seal(rustls::ContentType::ApplicationData, place, parts);
    }
}

/// writes `rest` as separate records
fn straight<B, T: AsRef<[u8]>>(
    key: &mut key::Seal,
    mut space: io::Space<'_, B>,
    rest: &mut bytes::Rest<T>,
) -> Result<(), io::Stall<B>> {
    let around = key.around();
    loop {
        use crate::record::ALERT;
        use std::iter::once;
        let left = rest.as_ref();
        if left.is_empty() {
            return Ok(());
        }
        if key.is_spent() {
            use dope_manifold::io::Why;
            return Err(io::Stall::new(Why::Room));
        }
        space.fits(record::MARGIN as u32 + 1)?;
        let whole = around + left.len().min(record::PLAIN);
        let place = space.cut(whole.min(space.left() - ALERT))?;
        let count = place.len() - around;
        let kind = rustls::ContentType::ApplicationData;
        key.seal(kind, place, once((0, &left[..count])));
        rest.take(count);
    }
}

/// writes as much of `text` as fits, returns the count
fn some<B>(
    key: &mut key::Seal,
    space: io::Space<'_, B>,
    text: &[u8],
) -> Result<usize, io::Stall<B>> {
    let mut rest = text.into();
    let said = straight(key, space, &mut rest);
    match (said, text.len() - rest.as_ref().len()) {
        (Err(stall), 0) => Err(stall),
        (_, count) => Ok(count),
    }
}

impl<'d, I: io::Io<'d, Peer = ()>> Go<'_, I, I::Load> {
    /// finishes the current record
    fn close(&mut self) {
        let (came, space) = self.wire.split(());
        self.page.seal(self.key, came.bytes(), space);
        self.page.text = 0;
        while let Ok(part) = self.page.lent.last() {
            part.take();
        }
    }
}

impl<'d, I: io::Io<'d, Peer = ()>> io::Io<'d> for Go<'_, I, I::Load> {
    type Peer = ();
    type Brand = I::Brand;
    type Load = I::Load;
    type Room<'r>
        = io::Space<'r, Self::Brand>
    where
        Self: 'r;

    fn now(&self) -> timer::Tick {
        self.wire.now()
    }

    fn landed(&self) -> timer::Tick {
        self.wire.landed()
    }

    fn wake(&self) -> wake::Wake<'d> {
        self.wire.wake()
    }

    fn is_ended(&self) -> bool {
        self.page.is_ended
    }

    fn taken(&self) -> u32 {
        self.page.start
    }

    fn spend(&mut self) -> Result<(), io::Stall<Self::Brand>> {
        self.wire.spend()
    }

    fn came(&mut self, (): ()) -> io::Input<'_> {
        let page = &mut *self.page;
        opened(self.wire.came(()), &mut page.start, page.open)
    }

    fn parts(&mut self, (): ()) -> (io::Input<'_>, io::Space<'_, Self::Brand>) {
        let page = &mut *self.page;
        let (came, space) = self.wire.split(());
        let input = opened(came, &mut page.start, page.open);
        (input, within(space, self.key, &mut page.text))
    }

    fn fin(&mut self) {
        self.page.is_fin = true;
    }

    fn pour(&mut self, (): (), bytes: &[u8]) -> Result<usize, io::Stall<Self::Brand>> {
        if self.page.text != 0 {
            match self.split(()).1.pour(bytes) {
                Ok(count) => return Ok(count),
                Err(_) => self.close(),
            }
        }
        some(self.key, self.wire.space(), bytes)
    }

    fn carry(
        &mut self,
        (): (),
        rest: &mut bytes::Rest<Self::Load>,
    ) -> Result<(), io::Stall<Self::Brand>> {
        if self.page.text != 0 {
            let left = rest.as_ref().len();
            match self.frame((), rest, left) {
                Ok((&mut [], count)) if count == left => return Ok(()),
                Err(_) if left == 0 => return Ok(()),
                _ => self.close(),
            }
        }
        straight(self.key, self.wire.space(), rest)
    }

    fn echo(&mut self, (): (), count: usize) -> Result<usize, io::Stall<Self::Brand>> {
        let page = &mut *self.page;
        let (at, from) = (page.text, page.start as usize);
        let (came, space) = self.wire.split(());
        let rest = &came.bytes()[from..page.open as usize];
        let rest = &rest[..count.min(rest.len())];
        let mut count = rest.len();
        if count == 0 {
            return Ok(0);
        }
        if at == 0 {
            count = some(self.key, space, rest)?;
        } else if let Ok((&mut [], place)) = within(space, self.key, &mut page.text).frame(count) {
            count = place.len();
            lend(&mut page.lent, (place, at), from, rest);
        } else {
            self.close();
            let (came, space) = self.wire.split(());
            count = some(self.key, space, &came.bytes()[from..][..count])?;
        }
        self.page.start += count as u32;
        Ok(count)
    }

    fn frame<const HEAD: usize>(
        &mut self,
        (): (),
        rest: &mut bytes::Rest<Self::Load>,
        most: usize,
    ) -> Result<(&mut [u8; HEAD], usize), io::Stall<Self::Brand>> {
        let left = rest.as_ref();
        let page = &mut *self.page;
        let at = page.text + HEAD as u32;
        let space = within(self.wire.space(), self.key, &mut page.text);
        let (head, place) = space.frame(left.len().min(most))?;
        let count = place.len();
        lend(&mut page.lent, (place, at), &*rest, left);
        rest.take(count);
        Ok((head, count))
    }
}
