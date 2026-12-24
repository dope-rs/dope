use crate::{
    app, codec,
    endpoint::{link, net},
    stream,
};
use dope_manifold::{io, post};

/// a connection's output, shared by its streams
pub(super) struct Way<'w, 'd, P, I> {
    pub(super) out: net::Out<'w, 'd, P, I>,
    pub(super) window: &'w mut [u8],
}

/// a stream's output for one turn
pub(super) struct Spout<'a, 'w, 'd, P, I> {
    pub(super) way: &'a mut Way<'w, 'd, P, I>,
    id: stream::Id,
    go: &'a mut stream::Go,
    wrote: u32,
    most: u32,
    near: Near,
    stop: Result<(), net::Stop>,
}

/// space reserved in the packet
#[derive(Clone, Copy, Eq, PartialEq)]
enum Near {
    None,
    Lent,
    Shut,
}

impl<'a, 'w, 'd, P: app::Path, I: post::Post<'d>> Spout<'a, 'w, 'd, P, I> {
    pub(super) fn new(
        way: &'a mut Way<'w, 'd, P, I>,
        (id, go): (stream::Id, &'a mut stream::Go),
    ) -> Self {
        Self {
            wrote: 0,
            most: way.window.len() as u32,
            near: Near::None,
            stop: Ok(()),
            way,
            id,
            go,
        }
    }

    /// out of buffer memory: allows only what can be sent now
    #[cold]
    pub(super) fn narrow(&mut self) {
        let out = &mut self.way.out;
        let most = self.go.cap.left().min(out.net.limits.credit.cap.left());
        match out.ready(usize::MAX) {
            Ok(room) => self.most = most.min(room as u64) as u32,
            Err(stop) => {
                self.most = 0;
                self.stop = Err(stop);
            }
        }
    }

    /// moves the bytes from the packet to the window
    #[cold]
    fn recall(&mut self) {
        let Way { out, window } = &mut *self.way;
        let bytes = out.net.draft.recall(self.wrote as usize);
        window[..bytes.len()].copy_from_slice(bytes);
        self.near = Near::None;
    }

    fn send(&mut self, bytes: &[u8], fin: bool) -> usize {
        if self.near == Near::Shut || self.go.is_behind() {
            return 0;
        }
        let mut rest = bytes;
        if let Err(stop) = self.way.out.stream(self.go, self.id, &mut rest, fin) {
            self.stop = Err(stop);
        }
        bytes.len() - rest.len()
    }

    pub(super) fn flush(&mut self, fin: bool) {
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
        let count = self.send(bytes, fin);
        if count < bytes.len() {
            self.go.keep(&bytes[count..]);
            self.most = 0;
        }
        if fin && self.go.end() != stream::End::Over {
            self.go.last();
        }
        self.way.window = window;
    }

    pub(super) fn pour<B>(&mut self, bytes: &[u8]) -> Result<usize, io::Stall<B>> {
        if self.wrote != 0 {
            self.flush(false);
        }
        let count = self.send(bytes, false);
        if count == 0 && !bytes.is_empty() {
            use dope_manifold::io::Why;
            return Err(io::Stall::new(Why::Room));
        }
        Ok(count)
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

    /// drops the output of a reset stream
    #[cold]
    pub(super) fn cut(&mut self) {
        self.way.out.net.draft.recall(0);
    }

    pub(super) fn block(self) -> Result<Option<net::Block>, codec::Code> {
        Ok(net::Stop::block(self.stop)?.err())
    }
}

fn space<'r, B>(window: &'r mut [u8], most: u32, wrote: &'r mut u32) -> io::Space<'r, B> {
    let is_whole = most as usize == window.len();
    let space = io::Space::new(&mut window[..most as usize], wrote);
    if is_whole { space } else { space.busy() }
}

impl<'r, 'd, P: app::Path, I: post::Post<'d>> io::Room<'r> for &'r mut Spout<'_, '_, 'd, P, I> {
    type Brand = I::Brand;

    fn near(self, most: usize) -> io::Space<'r, I::Brand> {
        if self.wrote != 0 || self.near != Near::None || self.stop.is_err() {
            return self.space();
        }
        match self.way.out.near(self.go, self.id, most) {
            Ok(Some(room)) => {
                self.near = Near::Lent;
                return io::Space::new(room, &mut self.wrote);
            }
            Ok(None) => {}
            Err(stop) => {
                self.near = Near::Shut;
                self.stop = Err(stop);
            }
        }
        space(self.way.window, self.most, &mut self.wrote)
    }

    fn space(self) -> io::Space<'r, I::Brand> {
        if self.near == Near::Lent {
            self.recall();
        }
        space(self.way.window, self.most, &mut self.wrote)
    }
}
