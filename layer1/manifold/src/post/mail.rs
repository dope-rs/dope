use crate::{
    conn, io,
    post::{self, state},
    worker,
};
use dope::queue;
use dope_sys::socket::addr;

pub(super) struct Mail<'t, 'd, N> {
    pub(super) state: &'t mut state::State<'d, N>,
    pub(super) lane: &'t queue::Lane<'d, conn::Gate<N>, queue::Page<'d>>,
    /// the cursor of an empty space
    pub(super) empty: u32,
}

impl<'d, N: worker::Nat> Mail<'_, 'd, N> {
    pub(super) fn next(
        &mut self,
        units: &mut io::Units,
    ) -> Result<Option<post::Letter<'d, N>>, io::Step> {
        if self.state.inbox.is_empty() {
            return Ok(None);
        }
        if self.state.queue.free.is_empty() {
            return Err(io::Step::Room);
        }
        if units.spend().is_err() {
            return Err(io::Step::Spent);
        }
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

impl<'t, 'd, N: worker::Nat> post::Post<'d> for Mail<'t, 'd, N> {
    type Turn = &'t ();

    fn space(&mut self, to: addr::Internet) -> queue::Space<'_> {
        let state = &mut *self.state;
        state.flush(self.lane);
        if state.queue.rights < state.queue.free.len()
            && let Some(page) = state.blanks.take()
        {
            state.write.insert((to, page)).1.space()
        } else {
            queue::Space::new(&mut [], &mut self.empty)
        }
    }

    fn right(&mut self) -> Result<post::Right<Self::Turn>, queue::Full> {
        use std::marker::PhantomData;
        if self.state.write.is_some() {
            self.state.flush(self.lane);
        }
        let state = &mut *self.state;
        if state.queue.rights >= state.queue.free.len() {
            return Err(queue::Full);
        }
        state.queue.rights += 1;
        Ok(post::Right(PhantomData))
    }

    fn back(&mut self, _: post::Right<Self::Turn>) {
        self.state.queue.rights -= 1;
    }

    fn blank(&mut self) -> Result<post::Page<'d>, queue::Full> {
        use dope::queue::Loan;
        let page = self.state.blanks.take().map(Loan::hide);
        page.ok_or(queue::Full)
    }

    fn free(&mut self, page: post::Page<'d>) {
        let (page, at) = self.show(page);
        self.state.blanks.put(at, page);
    }

    fn send(
        &mut self,
        _: post::Right<Self::Turn>,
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
