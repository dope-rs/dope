use crate::{
    app, codec,
    endpoint::{link, link::spout, net},
    stream,
};
use dope::{timer, wake};
use dope_manifold::{io, post};

/// received data of a stream
pub(super) trait Came {
    fn front(&mut self) -> &mut [u8];
    /// when it arrived, `None` for this pass
    fn landed(&self) -> Option<timer::Tick>;
    fn is_ended(&self) -> bool;
    fn read(&mut self, count: usize, now: timer::Tick) -> link::Took;
}

pub(super) struct Whole<'b>(pub(super) &'b mut [u8]);

pub(super) struct Piece<'a, 'b> {
    pub(super) come: &'a mut stream::Come,
    pub(super) from: Source<'b>,
}

pub(super) enum Source<'b> {
    Hand(&'b mut [u8]),
    Kept,
}

impl Came for Whole<'_> {
    fn front(&mut self) -> &mut [u8] {
        self.0
    }

    fn landed(&self) -> Option<timer::Tick> {
        None
    }

    fn is_ended(&self) -> bool {
        true
    }

    fn read(&mut self, count: usize, _: timer::Tick) -> link::Took {
        if count == self.0.len() {
            link::Took::Whole
        } else {
            link::Took::Short
        }
    }
}

impl Came for Piece<'_, '_> {
    fn front(&mut self) -> &mut [u8] {
        match &mut self.from {
            Source::Hand(bytes) => bytes,
            Source::Kept => self.come.front(),
        }
    }

    fn landed(&self) -> Option<timer::Tick> {
        match &self.from {
            Source::Hand(_) => None,
            Source::Kept => self.come.landed(),
        }
    }

    fn is_ended(&self) -> bool {
        self.come.is_ended(match &self.from {
            Source::Hand(bytes) => bytes.len(),
            Source::Kept => 0,
        })
    }

    fn read(&mut self, count: usize, now: timer::Tick) -> link::Took {
        let lent = match &self.from {
            Source::Hand(bytes) => Some((&**bytes, now)),
            Source::Kept => None,
        };
        self.come.take(count, lent);
        if self.come.is_over() {
            link::Took::Whole
        } else {
            link::Took::Short
        }
    }
}

/// a stream during one turn of its app
pub(super) struct Lane<'a, 'w, 'd, A: app::App<'d>, I, C> {
    came: C,
    start: u32,
    fin: bool,
    pub(super) spout: spout::Spout<'a, 'w, 'd, A::Path, I>,
}

pub(super) struct Told {
    pub(super) step: io::Step,
    pub(super) count: usize,
    pub(super) say: Option<app::Say>,
    pub(super) block: Option<net::Block>,
    pub(super) is_ended: bool,
}

pub(super) struct Top<'a, 'd, A: app::App<'d>> {
    pub(super) app: &'a mut A,
    pub(super) hold: &'a mut app::Hold,
    pub(super) host: &'a mut A::Host,
    pub(super) is_short: bool,
}

impl<'a, 'd, A: app::App<'d>> Top<'a, 'd, A> {
    /// splits into the app's part and the output
    pub(super) fn split<I: post::Post<'d>>(
        core: &'a mut link::Core<'_, 'd, A, I>,
        window: &'a mut [u8],
    ) -> (Self, spout::Way<'a, 'd, A::Path, I>) {
        use crate::endpoint::net::Out;
        let out = Out {
            net: &mut core.own.net,
            keys: &mut core.open.keys,
            all: core.all,
            io: core.io,
        };
        let top = Self {
            app: &mut core.open.app,
            hold: &mut core.own.hold,
            host: core.host,
            is_short: core.room.is_short(A::TX),
        };
        (top, spout::Way { out, window })
    }
}

impl<'a, 'w, 'd, A: app::App<'d>, I: post::Post<'d>, C: Came> Lane<'a, 'w, 'd, A, I, C> {
    pub(super) fn new(
        way: &'a mut spout::Way<'w, 'd, A::Path, I>,
        (id, go, came): (stream::Id, &'a mut stream::Go, C),
    ) -> Self {
        Self {
            came,
            start: 0,
            fin: false,
            spout: spout::Spout::new(way, (id, go)),
        }
    }

    pub(super) fn end(
        mut self,
        step: io::Step,
        say: Option<app::Say>,
    ) -> Result<Told, codec::Code> {
        let count = self.start as usize;
        let read = self.came.read(count, self.spout.way.out.io.now());
        let is_ended = match step {
            io::Step::Close => true,
            io::Step::Rest => matches!(read, link::Took::Whole),
            _ => false,
        };
        if say.as_ref().is_some_and(|say| say.reset.is_some()) {
            self.spout.cut();
        } else {
            self.spout.flush(is_ended || self.fin);
        }
        self.told((step, is_ended), say)
    }

    pub(super) fn told(
        self,
        (step, is_ended): (io::Step, bool),
        say: Option<app::Say>,
    ) -> Result<Told, codec::Code> {
        Ok(Told {
            step,
            count: self.start as usize,
            say,
            block: self.spout.block()?,
            is_ended,
        })
    }
}

impl<'a, 'w, 'd, A: app::App<'d>, I: post::Post<'d>, C: Came> io::Io<'d>
    for Lane<'a, 'w, 'd, A, I, C>
{
    type Peer = ();
    type Brand = I::Brand;
    type Load = A::Load;
    type Room<'r>
        = &'r mut spout::Spout<'a, 'w, 'd, A::Path, I>
    where
        Self: 'r;

    fn now(&self) -> timer::Tick {
        self.spout.way.out.io.now()
    }

    fn landed(&self) -> timer::Tick {
        self.came.landed().unwrap_or(self.now())
    }

    fn wake(&self) -> wake::Wake<'d> {
        self.spout.way.out.io.wake()
    }

    fn is_ended(&self) -> bool {
        self.came.is_ended()
    }

    fn taken(&self) -> u32 {
        self.start
    }

    fn fin(&mut self) {
        self.fin = true;
    }

    fn spend(&mut self) -> Result<(), io::Stall<Self::Brand>> {
        self.spout.way.out.io.spend()
    }

    fn parts(&mut self, (): ()) -> (io::Input<'_>, Self::Room<'_>) {
        let bytes = &mut self.came.front()[self.start as usize..];
        (io::Input::new(bytes, &mut self.start), &mut self.spout)
    }

    fn pour(&mut self, (): (), bytes: &[u8]) -> Result<usize, io::Stall<Self::Brand>> {
        self.spout.pour(bytes)
    }
}
