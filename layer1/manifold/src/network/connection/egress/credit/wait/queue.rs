use std::mem;

use dope_core::driver::schedule::{maint, ready};
use o3::base::cell::region;

use dope_net::link::egress::create;
use crate::network::connection::egress::credit;
use crate::network::connection::egress::credit::wait::store::{Core, Granted, Idle, Kind, Nodes, Queued, Ready, Records, State, Waiting};
use crate::network::connection::egress::credit::wait::tree;

pub(in crate::network::connection::egress::credit) enum Resume {
    Waiting,
    Queued,
    Granted,
}

pub(in crate::network::connection::egress::credit) enum Cancelled {
    Idle,
    Busy,
}

struct Vacant<'a, 'b, 'd> {
    record: Idle<'a, 'd>,
    tree: &'a mut tree::State,
    nodes: &'a mut Nodes<'b>,
    ticket: &'a mut tree::Ticket,
    index: tree::Index,
}

impl<'d> Vacant<'_, '_, 'd> {
    fn poll(
        self,
        lane: credit::Lane<'_, 'd, credit::Ready<'d>>,
        key: ready::Retained<'d>,
        amount: credit::Queued,
    ) -> Result<Resume, dope_net::link::egress::Tickets> {
        let charge = amount.amount();
        let account = lane.account();
        let demand = credit::Demand::queued(account, amount);
        if demand == credit::Demand::<2>::ZERO || (self.tree.is_empty() && lane.is_covered(demand)) {
            unsafe { account.acquire(charge) };
            return Ok(Resume::Granted);
        }
        if self.tree.is_empty() { *self.ticket = tree::Ticket::FIRST; }
        let ticket = self.ticket.issue()?;
        let record = self.record.wait(self.index, Waiting { key, amount, bypasses: 0 });
        self.tree.insert(self.nodes, record.proof(), demand, ticket);
        Ok(Resume::Queued)
    }
}

pub(in crate::network::connection::egress::credit) struct Queue<'d> {
    store: Core<'d>,
    tree: tree::State,
    ticket: tree::Ticket,
}

impl<'d> Queue<'d> {
    pub(in crate::network::connection::egress::credit) fn try_new(
        lanes: dope_net::link::egress::lane::LaneCount,
    ) -> Result<Self, create::Error> {
        const {
            let store = mem::size_of::<Core<'d>>();
            let roots = mem::size_of::<tree::State>();
            let ticket = mem::size_of::<tree::Ticket>();
            assert!(store == 3 * mem::size_of::<usize>());
            assert!(roots == 3 * mem::size_of::<u32>());
            assert!(ticket == mem::size_of::<u32>());
            assert!(mem::align_of::<Core<'d>>() == mem::align_of::<usize>());
            assert!(mem::align_of::<tree::State>() == mem::align_of::<u32>());
            assert!(mem::align_of::<tree::Ticket>() == mem::align_of::<u32>());
            assert!(mem::align_of::<Self>() == mem::align_of::<usize>());
            assert!(mem::size_of::<Self>() == store + roots + ticket);
            assert!(mem::size_of::<Self>() == 5 * mem::size_of::<usize>());
        };
        Ok(Self {
            store: Core::try_new(lanes)?,
            tree: tree::State::new(),
            ticket: tree::Ticket::FIRST,
        })
    }

    pub(in crate::network::connection::egress::credit) fn is_busy(
        &self, lane: credit::Lane<'_, 'd, credit::Ready<'d>>,
    ) -> bool {
        self.store.is_busy(lane)
    }

    pub(in crate::network::connection::egress::credit) fn has_waiting(&self) -> bool {
        !self.tree.is_empty()
    }

    pub(in crate::network::connection::egress::credit) fn refresh(
        &mut self, lane: credit::Lane<'_, 'd, credit::Ready<'d>>,
    ) {
        let index = tree::Index::from(lane);
        let (mut records, mut nodes) = self.store.parts();
        let State::Waiting(record) = Records::state(&mut records, index) else { return; };
        let waiting = Queued::value(&record);
        let demand = credit::Demand::queued(lane.account(), waiting.amount);
        self.tree.refresh(&mut nodes, record.proof(), demand);
    }

    pub(in crate::network::connection::egress::credit) fn resume(
        &mut self,
        lane: credit::Lane<'_, 'd, credit::Ready<'d>>,
        key: ready::Retained<'d>,
        amount: credit::Queued,
    ) -> Result<Resume, dope_net::link::egress::Tickets> {
        let index = tree::Index::from(lane);
        let (mut records, mut nodes) = self.store.parts();
        let record = match Records::state(&mut records, index) {
            State::Idle(record) => record,
            State::Waiting(record) => {
                let waiting = Queued::value(&record);
                if waiting.key == key && waiting.amount == amount { return Ok(Resume::Waiting); }
                let demand = credit::Demand::queued(lane.account(), amount);
                let change = record.replace(Waiting { key, amount, bypasses: waiting.bypasses });
                self.tree.refresh(&mut nodes, change, demand);
                return Ok(Resume::Queued);
            }
            State::Granted(record) if Ready::matches(&record, key, amount) => {
                return Ok(Ready::take(record));
            }
            State::Granted(record) => Ready::cancel(record, lane.account()),
        };
        Vacant {
            record, tree: &mut self.tree, nodes: &mut nodes,
            ticket: &mut self.ticket, index,
        }.poll(lane, key, amount)
    }

    pub(in crate::network::connection::egress::credit) fn cancel(
        &mut self, lane: credit::Lane<'_, 'd, credit::Ready<'d>>,
    ) -> Cancelled {
        let index = tree::Index::from(lane);
        let (mut records, mut nodes) = self.store.parts();
        match Records::state(&mut records, index) {
            State::Idle(_) => Cancelled::Idle,
            State::Waiting(record) => {
                self.tree.remove(&mut nodes, Queued::clear(record));
                Cancelled::Busy
            }
            State::Granted(record) => {
                Ready::cancel(record, lane.account());
                Cancelled::Busy
            }
        }
    }
}

impl<'d> credit::Pool<'d, credit::Ready<'d>> {
    pub(in crate) fn maintain(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        work: maint::Work<'_, 'd>,
    ) {
        while self.has_work() {
            let Some(_permit) = work.permit() else { return; };
            self.mode.pending.set(false);
            let wait = token.borrow_mut(&self.mode.wait);
            let shared = credit::Amount::from_raw(self.store.shared.get());
            let nodes = wait.store.nodes();
            let Some(oldest) = wait.tree.oldest(&nodes) else { return; };
            let Some(selected) = wait.tree.eligible(&nodes, shared) else { return; };
            if selected != oldest && !wait.store.try_bypass(oldest) { return; }
            let (records, mut nodes) = wait.store.parts();
            let record = unsafe { &mut *records.pointer.as_ptr().add(selected.offset()) };
            wait.tree.remove(&mut nodes, tree::Waiting::new(selected.index()));
            let waiting = unsafe { &*record.payload.waiting };
            match self.mode.owner.ready().try_activate(waiting.key) {
                Ok(()) => {
                    let lane = credit::Lane {
                        pool: self,
                        index: dope_net::link::egress::lane::Lane::at(selected.position()),
                    };
                    let amount = waiting.amount.amount();
                    unsafe { lane.account().acquire(amount) };
                    record.payload.granted = mem::ManuallyDrop::new(Granted {
                        key: waiting.key, amount,
                    });
                    record.kind = Kind::Granted;
                }
                Err(ready::Stale) => record.kind = Kind::Idle,
            }
            self.mode.pending.set(wait.has_waiting());
        }
    }

    pub(in crate) fn drop_grants(&mut self) {
        let accounting = &self.store;
        let wait = self.mode.wait.get_mut();
        let (_, records, _) = wait.store.memory.parts_mut();
        for (state, record) in accounting.lanes.iter().zip(records.iter_mut()) {
            if let Kind::Granted = record.kind {
                let amount = unsafe { (&*record.payload.granted).amount };
                record.kind = Kind::Idle;
                let account = credit::Account { store: accounting, state };
                unsafe { account.release(amount) };
            }
        }
    }
}
