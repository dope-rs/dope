use crate::{
    conn, io,
    post::{self, state},
    worker,
};
use dope::{queue, timer, wake};
use dope_sys::socket::addr;

pub(super) struct Mail<'t, 'd, N> {
    pub(super) state: &'t mut state::State<'d, N>,
    pub(super) lane: &'t queue::Lane<'d, conn::Gate<N>, queue::Page<'d>>,
    pub(super) wake: wake::Wake<'d>,
    pub(super) now: timer::Tick,
    pub(super) units: u32,
    /// cursors of an empty input and an empty space
    pub(super) empty: [u32; 2],
}

impl<'t, 'd, N: worker::Nat> Mail<'t, 'd, N> {
    pub(super) fn next(&mut self) -> Result<Option<post::Letter<'d, N>>, io::Stall<io::Here<'t>>> {
        use crate::io::Io as _;
        if self.state.inbox.is_empty() {
            return Ok(None);
        }
        if self.state.queue.free.is_empty() {
            return Err(io::Stall::new(io::Why::Room));
        }
        self.spend()?;
        Ok(self.state.inbox.pop_front())
    }

    pub(super) fn leave(&mut self, page: post::Leaf<'d, N>, way: Option<post::Way>) {
        self.state.flush(self.lane);
        let Some(way) = way else {
            return self.state.home.push(page);
        };
        self.state.queue.put(&way, page);
    }

    fn show(&self, page: post::Page<'d>) -> (post::Leaf<'d, N>, usize) {
        let (page, index) = self.lane.show(page);
        (page, index - self.state.blanks.base)
    }
}

impl<'t, 'd, N: worker::Nat> io::Io<'d> for Mail<'t, 'd, N> {
    type Peer = addr::Internet;
    type Brand = io::Here<'t>;
    type Load = &'d [u8];
    type Room<'r>
        = io::Space<'r, Self::Brand>
    where
        Self: 'r;

    fn now(&self) -> timer::Tick {
        self.now
    }

    fn landed(&self) -> timer::Tick {
        self.now
    }

    fn wake(&self) -> wake::Wake<'d> {
        self.wake
    }

    fn is_ended(&self) -> bool {
        false
    }

    fn taken(&self) -> u32 {
        0
    }

    fn fin(&mut self) {
        self.state.flush(self.lane);
    }

    fn spend(&mut self) -> Result<(), io::Stall<Self::Brand>> {
        let left = self.units.checked_sub(1);
        self.units = left.ok_or(io::Stall::new(io::Why::Spent))?;
        Ok(())
    }

    fn parts(&mut self, to: Self::Peer) -> (io::Input<'_>, io::Space<'_, Self::Brand>) {
        let state = &mut *self.state;
        state.flush(self.lane);
        let [start, end] = &mut self.empty;
        let space = if state.queue.rights < state.queue.free.len()
            && let Some(page) = state.blanks.take()
        {
            io::Space::over(state.write.insert((to, page)).1.space(), 0, None)
        } else {
            io::Space::new(&mut [], end).busy()
        };
        (io::Input::new(&mut [], start), space)
    }

    fn pour(&mut self, to: Self::Peer, bytes: &[u8]) -> Result<usize, io::Stall<Self::Brand>> {
        self.split(to).1.put(bytes)?;
        Ok(bytes.len())
    }
}

impl<'d, N: worker::Nat> post::Post<'d> for Mail<'_, 'd, N> {
    fn right(&mut self) -> Result<post::Right<Self::Brand>, io::Stall<Self::Brand>> {
        use std::marker::PhantomData;
        if self.state.write.is_some() {
            self.state.flush(self.lane);
        }
        let queue = &mut self.state.queue;
        if queue.rights >= queue.free.len() {
            return Err(io::Stall::new(io::Why::Room));
        }
        queue.rights += 1;
        Ok(post::Right(PhantomData))
    }

    fn back(&mut self, _: post::Right<Self::Brand>) {
        self.state.queue.rights -= 1;
    }

    fn blank(&mut self) -> Result<post::Page<'d>, io::Stall<Self::Brand>> {
        use dope::queue::Loan;
        let page = self.state.blanks.take().map(Loan::hide);
        page.ok_or(io::Stall::new(io::Why::Room))
    }

    fn free(&mut self, page: post::Page<'d>) {
        let (page, at) = self.show(page);
        self.state.blanks.put(at, page);
    }

    fn send(
        &mut self,
        _: post::Right<Self::Brand>,
        page: post::Page<'d>,
        way: post::Way,
    ) -> post::Held {
        self.state.flush(self.lane);
        self.state.queue.rights -= 1;
        let (page, at) = self.show(page);
        self.state.blanks.rows[at] = state::Place::Away;
        self.state.queue.put(&way, page);
        post::Held(at as u32)
    }

    fn keep(&mut self, page: post::Page<'d>) -> post::Held {
        let (page, at) = self.show(page);
        self.state.blanks.rows[at] = state::Place::Home(page);
        post::Held(at as u32)
    }

    fn take(&mut self, held: post::Held) -> Result<post::Page<'d>, post::Held> {
        use std::mem::replace;
        let place = &mut self.state.blanks.rows[held.0 as usize];
        if matches!(place, state::Place::Home(_))
            && let state::Place::Home(page) = replace(place, state::Place::Open)
        {
            return Ok(page.hide());
        }
        Err(held)
    }

    fn edit(&mut self, held: &post::Held) -> Option<&mut queue::Page<'d>> {
        match &mut self.state.blanks.rows[held.0 as usize] {
            state::Place::Home(page) => Some(page),
            _ => None,
        }
    }

    fn drop(&mut self, held: post::Held) {
        self.state.blanks.drop(held);
    }

    fn left(&self) -> u32 {
        self.state.blanks.left
    }
}
