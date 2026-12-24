use crate::{
    app, codec,
    endpoint::{link, net},
    stream,
};
use dope::queue;
use dope_manifold::{conn, io, post};
use o3::data::bytes;

/// a connection's output, shared by its streams
pub(super) struct Way<'w, 'd, P, I> {
    pub(super) out: net::Out<'w, 'd, P, I>,
    pub(super) window: &'w mut [u8],
    pub(super) purse: conn::Ranks<'d>,
}

/// a stream's output for one turn
pub(super) struct Spout<'a, 'w, 'd, P, I> {
    way: &'a mut Way<'w, 'd, P, I>,
    id: stream::Id,
    go: &'a mut stream::Go,
    wrote: u32,
    fill: Fill,
    near: Near,
    fin: bool,
    stop: Result<(), net::Stop>,
}

/// how the turn of a stream ended
pub(super) struct Told {
    pub(super) step: io::Step,
    pub(super) count: usize,
    pub(super) say: Option<app::Say>,
    pub(super) block: Option<net::Block>,
    pub(super) is_ended: bool,
    /// memory was short: it could write no more than the packets take
    pub(super) is_short: bool,
}

/// how much of the window may be written
#[derive(Clone, Copy)]
enum Fill {
    /// nothing has asked for it yet
    New,
    Whole,
    /// so many bytes: what the packets take now
    Part(u32),
}

/// space reserved in the packet
#[derive(Clone, Copy, Eq, PartialEq)]
enum Near {
    None,
    Lent,
    Shut,
}

impl<P, I> Way<'_, '_, P, I> {
    /// whether there is no room for a window of what we make
    fn is_short(&self) -> bool {
        self.purse.is_short() && !self.purse.is_free(self.window.len() as u32)
    }
}

impl<'a, 'w, 'd, P: app::Path, I: post::Post<'d>> Spout<'a, 'w, 'd, P, I> {
    pub(super) fn new(
        way: &'a mut Way<'w, 'd, P, I>,
        (id, go): (stream::Id, &'a mut stream::Go),
    ) -> Self {
        Self {
            wrote: 0,
            fill: Fill::New,
            near: Near::None,
            fin: false,
            stop: Ok(()),
            way,
            id,
            go,
        }
    }

    /// memory is short: allows only what can be sent now
    #[cold]
    fn narrow(&mut self) {
        let out = &mut self.way.out;
        let most = self.go.cap.left().min(out.net.limits.credit.cap.left());
        let least = match self.wrote {
            0 => usize::MAX,
            wrote => wrote as usize,
        };
        let mut part = 0;
        match out.ready(least) {
            Ok(room) => part = most.min(room as u64) as u32,
            Err(stop) => self.stop = Err(stop),
        }
        self.fill = Fill::Part(part);
    }

    /// keeps what no packet has taken; for a whole window of it there was room when it was written
    #[cold]
    fn keep(&mut self, rest: &[u8]) {
        use dope_manifold::conn::Kept;
        let (purse, now) = (self.way.purse, self.way.out.now);
        let loan = purse.owe(0, rest.len() as u32, now);
        self.go.keep(Kept::made(loan, rest));
        self.fill = Fill::Part(0);
    }

    /// moves the bytes from the packet to the window
    #[cold]
    fn recall(&mut self) {
        let Way { out, window, .. } = &mut *self.way;
        let bytes = out.net.draft.recall(self.wrote as usize);
        window[..bytes.len()].copy_from_slice(bytes);
        self.near = Near::None;
    }

    /// puts bytes into packets at once, returns how many
    fn pack(&mut self, bytes: &[u8], fin: bool) -> usize {
        if self.near == Near::Shut || self.go.is_behind() {
            return 0;
        }
        let mut rest = bytes;
        if let Err(stop) = self.way.out.stream(self.go, self.id, &mut rest, fin) {
            self.stop = Err(stop);
        }
        bytes.len() - rest.len()
    }

    fn flush(&mut self, fin: bool) {
        use std::mem::take;
        let count = take(&mut self.wrote) as usize;
        if self.near == Near::Lent {
            self.near = Near::None;
            if count != 0 {
                return self.way.out.sent(self.go, self.id, (count, fin));
            }
            self.way.out.net.draft.recall(0);
        }
        let window = take(&mut self.way.window);
        let bytes = &window[..count];
        let count = self.pack(bytes, fin);
        if count < bytes.len() {
            self.keep(&bytes[count..]);
        }
        if fin && self.go.end() != stream::End::Over {
            self.go.last();
        }
        self.way.window = window;
    }

    /// the window, into which a frame begun in the packet moves
    fn window(&mut self) -> queue::Space<'_> {
        if self.near == Near::Lent {
            self.recall();
        }
        if let Fill::New = self.fill {
            self.fill = Fill::Whole;
            if self.way.is_short() {
                self.narrow();
            }
        }
        let mut most = self.way.window.len();
        if let Fill::Part(part) = self.fill {
            most = part as usize;
        }
        queue::Space::new(&mut self.way.window[..most], &mut self.wrote)
    }

    /// `near` while memory is short
    #[cold]
    fn tight(&mut self, most: usize) -> queue::Space<'_> {
        match self.way.out.near(self.go, self.id, most) {
            Ok(Some(_)) => {
                self.near = Near::Lent;
                return queue::Space::new(self.way.out.net.draft.lent(), &mut self.wrote);
            }
            Ok(None) => {}
            Err(stop) => {
                self.near = Near::Shut;
                self.stop = Err(stop);
            }
        }
        self.window()
    }

    /// ends the stream, `Whole` if all of it was sent
    pub(super) fn last(&mut self) -> link::Took {
        if self.near == Near::Lent && self.wrote != 0 {
            self.near = Near::None;
            self.way
                .out
                .sent(self.go, self.id, (self.wrote as usize, true));
            return link::Took::Whole;
        }
        self.flush(true);
        if self.go.end() == stream::End::Over && self.stop.is_ok() {
            link::Took::Whole
        } else {
            link::Took::Short
        }
    }

    /// ends the turn; the output of a reset stream is dropped
    pub(super) fn end(
        mut self,
        (step, count, read): (io::Step, usize, link::Took),
        say: Option<app::Say>,
    ) -> Result<Told, codec::Code> {
        let is_ended = match step {
            io::Step::Close => true,
            io::Step::Rest => matches!(read, link::Took::Whole),
            _ => false,
        };
        if say.as_ref().is_some_and(|say| say.reset.is_some()) {
            self.cut();
        } else {
            self.flush(is_ended || self.fin);
        }
        self.told((step, count, is_ended), say)
    }

    pub(super) fn told(
        self,
        (step, count, is_ended): (io::Step, usize, bool),
        say: Option<app::Say>,
    ) -> Result<Told, codec::Code> {
        Ok(Told {
            step,
            count,
            say,
            block: net::Stop::block(self.stop)?.err(),
            is_ended,
            is_short: matches!(self.fill, Fill::Part(_)),
        })
    }

    #[cold]
    fn cut(&mut self) {
        self.way.out.net.draft.recall(0);
    }
}

impl<'s, 'd, L, P, I> io::Out<'s, L> for Spout<'_, '_, 'd, P, I>
where
    L: AsRef<[u8]> + Clone,
    P: app::Path,
    I: post::Post<'d>,
{
    fn space(&mut self) -> queue::Space<'_> {
        self.window()
    }

    fn near(&mut self, most: usize) -> queue::Space<'_> {
        if self.wrote != 0 || self.near != Near::None || self.stop.is_err() {
            return self.window();
        }
        if self.way.is_short() {
            return self.tight(most);
        }
        let Way { out, window, .. } = &mut *self.way;
        match out.near(self.go, self.id, most) {
            Ok(Some(room)) => {
                self.near = Near::Lent;
                return queue::Space::new(room, &mut self.wrote);
            }
            Ok(None) => {}
            Err(stop) => {
                self.near = Near::Shut;
                self.stop = Err(stop);
            }
        }
        self.fill = Fill::Whole;
        queue::Space::new(window, &mut self.wrote)
    }

    fn send(&mut self, mut text: io::Text<'_, 's, L>) -> Result<(), io::Step> {
        while !text.bytes().is_empty() {
            if self.wrote != 0 {
                self.flush(false);
            }
            let count = self.pack(text.bytes(), false);
            if count == 0 {
                return Err(io::Step::Room);
            }
            text.skip(count);
        }
        Ok(())
    }

    fn frame<const HEAD: usize>(
        &mut self,
        rest: &mut bytes::Rest<L>,
        most: usize,
    ) -> Result<(&mut [u8; HEAD], usize), queue::Full> {
        io::Text::Load(rest).frame(self.window(), most)
    }

    fn tide(&mut self) -> io::Tide {
        let is_tight = self.near != Near::Lent && matches!(self.fill, Fill::Part(_));
        if is_tight || self.wrote != 0 {
            io::Tide::Busy
        } else {
            io::Tide::Clear
        }
    }

    fn fin(&mut self) {
        self.fin = true;
    }
}
