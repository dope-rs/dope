use std::mem::{ManuallyDrop, align_of, size_of};
use std::{cell, task};

use dope_core::driver::{
    self,
    schedule::{
        maint,
        ready::{self, Retained, Stale},
    },
};
use dope_net::link::egress::{self, create, data::position, lane::Capacity};
use o3::base::cell::region;

use crate::network::conn::egress::{
    metadata::{self, arena},
    reserve::{Entries, demand::Mode},
};

pub(crate) use account::Account;
pub(crate) use amount::Amount;
use demand::Demand;
pub(crate) use lane::Lane;
use store::{Core, Granted, Idle, Kind, Nodes, Records, State, Waiting};
pub(crate) use stored::{Prefix, Stored};

mod account;
mod amount;
mod demand;
mod lane;
mod store;
mod stored;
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
    ) -> Result<(), egress::Admission> {
        Lane::new(queue)
            .account()
            .try_acquire(amount)
            .map_err(|cause| egress::Admission::Credit {
                lane: queue.lane,
                requested: egress::Credit::new(amount.entries(), amount.resident()),
                cause,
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

pub(crate) struct Pool<'d, M = metadata::Local> {
    pub(crate) store: arena::Store<'d>,
    pub(crate) mode: M,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct Queued {
    entries: Entries,
    resident: egress::Resident,
}

impl Queued {
    pub(crate) const fn new(entries: Entries, resident: egress::Resident) -> Self {
        Self { entries, resident }
    }

    pub(crate) const fn one(resident: egress::Resident) -> Self {
        Self {
            entries: Entries::One,
            resident,
        }
    }

    pub(crate) const fn amount(self) -> Amount {
        Amount::new(self.entries.into_credit(), self.resident)
    }
}

impl<'d> Pool<'d, Ready<'d>> {
    pub(crate) fn has_work(&self) -> bool {
        self.mode.pending.get()
    }

    pub(crate) fn try_driver(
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
        if self.tree.is_empty() {
            *self.ticket = tree::Ticket::FIRST;
        }
        let ticket = self.ticket.issue()?;
        let record = self.record.wait(
            self.index,
            Waiting {
                key,
                amount,
                bypasses: 0,
            },
        );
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
    fn try_new(lanes: Capacity) -> Result<Self, create::Error> {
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

    fn is_busy(&self, lane: Lane<'_, 'd, Ready<'d>>) -> bool {
        self.store.is_busy(lane)
    }

    fn has_waiting(&self) -> bool {
        !self.tree.is_empty()
    }

    fn refresh(&mut self, lane: Lane<'_, 'd, Ready<'d>>, account: Account<'_, 'd>) {
        let index = tree::Index::from(lane);
        let (mut records, mut nodes) = self.store.parts();
        let State::Waiting(record) = Records::state(&mut records, index) else {
            return;
        };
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
                if waiting.key == key && waiting.amount == amount {
                    return Ok(Resume::Waiting);
                }
                let demand = Demand::queued(lane.account(), amount);
                let change = record.replace(Waiting {
                    key,
                    amount,
                    bypasses: waiting.bypasses,
                });
                self.tree.refresh(&mut nodes, change, demand);
                return Ok(Resume::Queued);
            }
            State::Granted(record) if store::Ready::matches(&record, key, amount) => {
                return Ok(store::Ready::take(record));
            }
            State::Granted(record) => store::Ready::cancel(record, lane.account()),
        };
        Vacant {
            record,
            tree: &mut self.tree,
            nodes: &mut nodes,
            ticket: &mut self.ticket,
            index,
        }
        .poll(lane, key, amount)
    }

    fn cancel(&mut self, lane: Lane<'_, 'd, Ready<'d>>) -> Cancelled {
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
    pub(crate) fn maintain(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        work: maint::Work<'_, 'd>,
    ) {
        while self.has_work() {
            let Some(_permit) = work.permit() else {
                return;
            };
            self.mode.pending.set(false);
            let wait = token.borrow_mut(&self.mode.wait);
            let shared = Amount::from_raw(self.store.shared.get());
            let nodes = wait.store.nodes();
            let Some(oldest) = wait.tree.oldest(&nodes) else {
                return;
            };
            let Some(selected) = wait.tree.eligible(&nodes, shared) else {
                return;
            };
            if selected != oldest && wait.store.try_bypass(oldest).is_break() {
                return;
            }
            let (records, mut nodes) = wait.store.parts();
            let record = unsafe { &mut *records.pointer.as_ptr().add(selected.offset()) };
            wait.tree
                .remove(&mut nodes, tree::Waiting::new(selected.index()));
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
                        key: waiting.key,
                        amount,
                    });
                    record.kind = Kind::Granted;
                }
                Err(Stale) => record.kind = Kind::Idle,
            }
            self.mode.pending.set(wait.has_waiting());
        }
    }
}

pub struct Ready<'d> {
    owner: driver::Reference<'d>,
    wait: region::Value<region::Identity<'d>, Queue<'d>>,
    pending: cell::Cell<bool>,
}

impl<'d> Ready<'d> {
    fn try_new(
        token: &region::Token<region::Identity<'d>>,
        owner: driver::Reference<'d>,
        lanes: Capacity,
    ) -> Result<Self, create::Error> {
        Ok(Self {
            owner,
            wait: token.bind(Queue::try_new(lanes)?),
            pending: cell::Cell::new(false),
        })
    }

    fn cancel(&self, token: &mut region::Token<region::Identity<'d>>, lane: Lane<'_, 'd, Self>) {
        let wait = token.borrow_mut(&self.wait);
        if let Cancelled::Busy = wait.cancel(lane) {
            self.pending.set(wait.has_waiting());
        }
    }

    pub(crate) fn poll<T, K: Copy, D: Mode, P: position::State>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        queue: metadata::Queue<'_, 'd, T, K, Self, D, P>,
        queued: Queued,
        target: ready::Target<'d>,
    ) -> task::Poll<Result<(), egress::Tickets>> {
        let lane = Lane::new(queue);
        let key = target.key();
        let wait = token.borrow_mut(&self.wait);
        let state = wait.resume(lane, key, queued);
        if !matches!(state, Ok(Resume::Waiting)) {
            self.pending.set(wait.has_waiting());
        }
        match state? {
            Resume::Waiting | Resume::Queued => task::Poll::Pending,
            Resume::Granted => task::Poll::Ready(Ok(())),
        }
    }
}

impl<'d> Access<'d> for Ready<'d> {
    fn try_acquire<T, K: Copy, D: Mode, P: position::State>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        queue: metadata::Queue<'_, 'd, T, K, Self, D, P>,
        amount: Amount,
    ) -> Result<(), egress::Admission> {
        let lane = Lane::new(queue);
        let index = lane.index;
        let wait = token.borrow(&self.wait);
        if wait.is_busy(lane) {
            return Err(egress::Admission::Busy {
                lane: index,
                requested: egress::Credit::new(amount.entries(), amount.resident()),
            });
        }
        let account = lane.account();
        if wait.has_waiting() {
            let demand = account.demand(amount);
            if demand != Demand::ZERO {
                return Err(egress::Admission::Queued {
                    lane: index,
                    requested: egress::Credit::new(amount.entries(), amount.resident()),
                    demand: egress::Credit::new(demand.entries(), demand.resident()),
                });
            }
            unsafe { account.acquire(amount) };
            return Ok(());
        }
        account
            .try_acquire(amount)
            .map_err(|cause| egress::Admission::Credit {
                lane: index,
                requested: egress::Credit::new(amount.entries(), amount.resident()),
                cause,
            })
    }

    fn refund(
        token: &mut region::Token<region::Identity<'d>>,
        lane: Lane<'_, 'd, Self>,
        account: Account<'_, 'd>,
        amount: Amount,
    ) {
        unsafe { account.release(amount) };
        let mode = &lane.pool.mode;
        let wait = token.borrow_mut(&mode.wait);
        wait.refresh(lane, account);
        mode.pending.set(wait.has_waiting());
    }
}
