use std::mem::{ManuallyDrop, align_of, size_of};

use dope_core::driver::{
    self,
    schedule::{maint, ready::{Retained, Stale}},
};
use dope_net::link::egress::{self, create, data::position, lane::LaneCount};
use o3::base::cell::region;

use crate::network::conn::egress::{
    metadata::{self, arena},
    reserve::{Entries, demand::Mode},
};

pub(in crate) use account::Account;
pub(in crate) use amount::Amount;
use demand::Demand;
pub(in crate) use lane::Lane;
pub(in crate) use ready::Ready;
pub(in crate) use stored::{Prefix, Stored};
use store::{Core, Granted, Idle, Kind, Nodes, Records, State, Waiting};

mod account;
mod amount;
mod demand;
mod lane;
mod ready;
mod stored;
mod store;
mod tree;

pub trait Access<'d>: Sized {
    fn try_acquire<T, K: Copy, D: Mode, P: position::State>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        queue: metadata::Queue<'_, 'd, T, K, Self, D, P>,
        amount: Amount,
    ) -> Result<(), egress::Admission>;

    fn refund(
        token: &mut region::Token<region::Identity<'d>>,
        lane: Lane<'_, 'd, Self>,
        account: Account<'_, 'd>,
        amount: Amount,
    );
}

impl<'d> Access<'d> for metadata::Local {
    fn try_acquire<T, K: Copy, D: Mode, P: position::State>(
        &self,
        _: &mut region::Token<region::Identity<'d>>,
        queue: metadata::Queue<'_, 'd, T, K, Self, D, P>,
        amount: Amount,
    ) -> Result<(), egress::Admission>
    {
        Lane::new(queue).account().try_acquire(amount).map_err(|cause| {
            egress::Admission::Credit {
                lane: queue.lane,
                requested: egress::Credit::new(amount.entries(), amount.resident()),
                cause,
            }
        })
    }

    fn refund(
        _: &mut region::Token<region::Identity<'d>>,
        _: Lane<'_, 'd, Self>,
        account: Account<'_, 'd>,
        amount: Amount,
    ) {
        unsafe { account.release(amount) };
    }
}

pub(in crate) struct Pool<'d, M = metadata::Local> {
    pub(in crate) store: arena::Store<'d>,
    pub(in crate) mode: M,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate) struct Queued {
    entries: Entries,
    resident: egress::Resident,
}

impl Queued {
    pub(in crate) const fn new(entries: Entries, resident: egress::Resident) -> Self {
        Self { entries, resident }
    }

    pub(in crate) const fn one(resident: egress::Resident) -> Self {
        Self { entries: Entries::One, resident }
    }

    pub(in crate) const fn amount(self) -> Amount {
        Amount::new(self.entries.into_credit(), self.resident)
    }
}

impl<'d> Pool<'d, Ready<'d>> {
    pub(in crate) fn has_work(&self) -> bool { self.mode.pending.get() }

    pub(in crate) fn try_driver(
        token: &region::Token<region::Identity<'d>>,
        store: arena::Store<'d>,
        owner: driver::Reference<'d>,
    ) -> Result<Self, create::Error> {
        let mode = Ready::try_new(token, owner, store.count)?;
        Ok(Self { store, mode })
    }
}

enum Resume {
    Waiting,
    Queued,
    Granted,
}

enum Cancelled {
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
        lane: Lane<'_, 'd, Ready<'d>>,
        key: Retained<'d>,
        amount: Queued,
    ) -> Result<Resume, egress::Tickets> {
        let charge = amount.amount();
        let account = lane.account();
        let demand = Demand::queued(account, amount);
        if demand == Demand::<2>::ZERO || (self.tree.is_empty() && lane.is_covered(demand)) {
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

struct Queue<'d> {
    store: Core<'d>,
    tree: tree::State,
    ticket: tree::Ticket,
}

impl<'d> Queue<'d> {
    fn try_new(
        lanes: LaneCount,
    ) -> Result<Self, create::Error> {
        const {
            let store = size_of::<Core<'d>>();
            let roots = size_of::<tree::State>();
            let ticket = size_of::<tree::Ticket>();
            assert!(store == 3 * size_of::<usize>());
            assert!(roots == 3 * size_of::<u32>());
            assert!(ticket == size_of::<u32>());
            assert!(align_of::<Core<'d>>() == align_of::<usize>());
            assert!(align_of::<tree::State>() == align_of::<u32>());
            assert!(align_of::<tree::Ticket>() == align_of::<u32>());
            assert!(align_of::<Self>() == align_of::<usize>());
            assert!(size_of::<Self>() == store + roots + ticket);
            assert!(size_of::<Self>() == 5 * size_of::<usize>());
        };
        Ok(Self {
            store: Core::try_new(lanes)?,
            tree: tree::State::new(),
            ticket: tree::Ticket::FIRST,
        })
    }

    fn is_busy(
        &self, lane: Lane<'_, 'd, Ready<'d>>,
    ) -> bool {
        self.store.is_busy(lane)
    }

    fn has_waiting(&self) -> bool {
        !self.tree.is_empty()
    }

    fn refresh(
        &mut self,
        lane: Lane<'_, 'd, Ready<'d>>,
        account: Account<'_, 'd>,
    ) {
        let index = tree::Index::from(lane);
        let (mut records, mut nodes) = self.store.parts();
        let State::Waiting(record) = Records::state(&mut records, index) else { return; };
        let waiting = store::Queued::value(&record);
        let demand = Demand::queued(account, waiting.amount);
        self.tree.refresh(&mut nodes, record.proof(), demand);
    }

    fn resume(
        &mut self,
        lane: Lane<'_, 'd, Ready<'d>>,
        key: Retained<'d>,
        amount: Queued,
    ) -> Result<Resume, egress::Tickets> {
        let index = tree::Index::from(lane);
        let (mut records, mut nodes) = self.store.parts();
        let record = match Records::state(&mut records, index) {
            State::Idle(record) => record,
            State::Waiting(record) => {
                let waiting = store::Queued::value(&record);
                if waiting.key == key && waiting.amount == amount { return Ok(Resume::Waiting); }
                let demand = Demand::queued(lane.account(), amount);
                let change = record.replace(Waiting { key, amount, bypasses: waiting.bypasses });
                self.tree.refresh(&mut nodes, change, demand);
                return Ok(Resume::Queued);
            }
            State::Granted(record) if store::Ready::matches(&record, key, amount) => {
                return Ok(store::Ready::take(record));
            }
            State::Granted(record) => store::Ready::cancel(record, lane.account()),
        };
        Vacant {
            record, tree: &mut self.tree, nodes: &mut nodes,
            ticket: &mut self.ticket, index,
        }.poll(lane, key, amount)
    }

    fn cancel(
        &mut self, lane: Lane<'_, 'd, Ready<'d>>,
    ) -> Cancelled {
        let index = tree::Index::from(lane);
        let (mut records, mut nodes) = self.store.parts();
        match Records::state(&mut records, index) {
            State::Idle(_) => Cancelled::Idle,
            State::Waiting(record) => {
                self.tree.remove(&mut nodes, store::Queued::clear(record));
                Cancelled::Busy
            }
            State::Granted(record) => {
                store::Ready::cancel(record, lane.account());
                Cancelled::Busy
            }
        }
    }
}

impl<'d> Pool<'d, Ready<'d>> {
    pub(in crate) fn maintain(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        work: maint::Work<'_, 'd>,
    ) {
        while self.has_work() {
            let Some(_permit) = work.permit() else { return; };
            self.mode.pending.set(false);
            let wait = token.borrow_mut(&self.mode.wait);
            let shared = Amount::from_raw(self.store.shared.get());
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
                    let lane = Lane {
                        pool: self,
                        index: selected.lane(),
                    };
                    let amount = waiting.amount.amount();
                    unsafe { lane.account().acquire(amount) };
                    record.payload.granted = ManuallyDrop::new(Granted {
                        key: waiting.key, amount,
                    });
                    record.kind = Kind::Granted;
                }
                Err(Stale) => record.kind = Kind::Idle,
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
                let account = Account { store: accounting, state };
                unsafe { account.release(amount) };
            }
        }
    }
}
