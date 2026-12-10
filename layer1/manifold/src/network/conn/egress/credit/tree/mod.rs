use std::num;

use dope_net::link::egress::{self, lane};

mod edit;

use edit::Edit;

use crate::network::conn::egress::credit::{self, demand::Demand};
pub(in crate::network::conn::egress::credit) use sealed::nodes::Nodes;

mod sealed;

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub(in crate::network::conn::egress::credit) struct Index(num::NonZero<u32>);

impl Index {
    /// Reuses the lane admitted by the queue's retained credit pool.
    pub(in crate::network::conn::egress::credit) const fn from<'d>(
        lane: credit::Lane<'_, 'd, credit::Ready<'d>>,
    ) -> Self {
        Self(lane.index.position())
    }

    pub(in crate::network::conn::egress::credit) const fn offset(self) -> usize {
        (self.0.get() - 1) as usize
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub(super) struct Waiting(Index);

impl Waiting {
    pub(super) fn fits(self, nodes: &Nodes<'_>, shared: credit::Amount) -> bool {
        let node = nodes.get(self.0);
        let entries = match node.entries {
            Entries::Zero => 0,
            Entries::One => 1,
            Entries::Two => 2,
        };
        egress::Entries::new(entries) <= shared.entries() && node.resident <= shared.resident()
    }

    pub(super) const fn lane(self) -> lane::Lane {
        lane::Lane::at(self.0.0)
    }

    pub(super) const fn offset(self) -> usize {
        self.0.offset()
    }

    /// The record at this index must be waiting in its original tree.
    pub(super) const unsafe fn linked(index: Index) -> Self {
        Self(index)
    }
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub(in crate::network::conn::egress::credit) struct Ticket(u32);

impl Ticket {
    pub(in crate::network::conn::egress::credit) const FIRST: Self = Self(0);

    pub(in crate::network::conn::egress::credit) fn issue(
        &mut self,
    ) -> Result<Self, egress::Tickets> {
        let issued = *self;
        self.0 = self.0.checked_add(1).ok_or(egress::Tickets)?;
        Ok(issued)
    }
}

/// Shared entry demand after this lane's protected credit has been applied.
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
enum Entries {
    Zero,
    One,
    Two,
}

impl Entries {
    fn from(demand: Demand<2>) -> Self {
        match demand.entries().raw() {
            0 => Self::Zero,
            1 => Self::One,
            _ => Self::Two,
        }
    }
}

#[derive(Clone, Copy)]
struct Oldest {
    ticket: Ticket,
    lane: Index,
}

impl Oldest {
    fn earlier(self, other: Option<Self>) -> Self {
        match other {
            Some(other) if other.ticket < self.ticket => other,
            _ => self,
        }
    }

    fn best(left: Option<Self>, right: Option<Self>) -> Option<Self> {
        match left {
            Some(left) => Some(left.earlier(right)),
            None => right,
        }
    }

    fn available(oldest: Option<Self>) -> Option<Waiting> {
        oldest.map(|oldest| Waiting(oldest.lane))
    }

    fn at(nodes: &Nodes<'_>, index: Option<Index>) -> Option<Self> {
        index.map(|index| nodes.get(index).oldest)
    }

    fn eligible(
        nodes: &Nodes<'_>,
        index: Option<Index>,
        resident: egress::Resident,
    ) -> Option<Self> {
        index.and_then(|index| {
            let current = nodes.get(index);
            if current.resident > resident {
                return Self::eligible(nodes, current.left, resident);
            }
            let left = Self::at(nodes, current.left);
            let own = Self {
                ticket: current.ticket,
                lane: index,
            };
            let right = Self::eligible(nodes, current.right, resident);
            Some(own.earlier(left).earlier(right))
        })
    }
}

pub(in crate::network::conn::egress::credit) struct Node {
    ticket: Ticket,
    oldest: Oldest,
    left: Option<Index>,
    right: Option<Index>,
    parent: Option<Index>,
    resident: egress::Resident,
    height: u8,
    entries: Entries,
}

impl Node {
    const fn waiting(
        lane: Index,
        resident: egress::Resident,
        entries: Entries,
        ticket: Ticket,
    ) -> Self {
        Self {
            ticket,
            oldest: Oldest { ticket, lane },
            left: None,
            right: None,
            parent: None,
            resident,
            height: 1,
            entries,
        }
    }

    fn height(nodes: &Nodes<'_>, index: Option<Index>) -> u8 {
        match index {
            Some(index) => nodes.get(index).height,
            None => 0,
        }
    }
}

pub(in crate::network::conn::egress::credit) struct State {
    zero: Option<Index>,
    one: Option<Index>,
    two: Option<Index>,
}

impl State {
    pub(in crate::network::conn::egress::credit) const fn new() -> Self {
        Self {
            zero: None,
            one: None,
            two: None,
        }
    }

    const fn get(&self, entries: Entries) -> Option<Index> {
        match entries {
            Entries::Zero => self.zero,
            Entries::One => self.one,
            Entries::Two => self.two,
        }
    }

    pub(in crate::network::conn::egress::credit) const fn is_empty(&self) -> bool {
        self.zero.is_none() && self.one.is_none() && self.two.is_none()
    }

    fn set(&mut self, entries: Entries, root: Option<Index>) {
        match entries {
            Entries::Zero => self.zero = root,
            Entries::One => self.one = root,
            Entries::Two => self.two = root,
        }
    }

    pub(in crate::network::conn::egress::credit) fn insert(
        &mut self,
        nodes: &mut Nodes<'_>,
        index: Index,
        demand: Demand<2>,
        ticket: Ticket,
    ) {
        let node = Node::waiting(index, demand.resident(), Entries::from(demand), ticket);
        self.insert_node(nodes, index, node);
    }

    pub(in crate::network::conn::egress::credit) fn remove(
        &mut self,
        nodes: &mut Nodes<'_>,
        waiting: Waiting,
    ) {
        let Waiting(index) = waiting;
        let entries = nodes.get(index).entries;
        let root = Edit::new(nodes).remove(self.get(entries), index);
        self.set(entries, root);
    }

    pub(in crate::network::conn::egress::credit) fn refresh(
        &mut self,
        nodes: &mut Nodes<'_>,
        waiting: Waiting,
        demand: Demand<2>,
    ) {
        let Waiting(index) = waiting;
        let node = nodes.get(index);
        let ticket = node.ticket;
        let entries = Entries::from(demand);
        if node.entries == entries && node.resident == demand.resident() {
            return;
        }
        self.remove(nodes, waiting);
        self.insert_node(
            nodes,
            index,
            Node::waiting(index, demand.resident(), entries, ticket),
        );
    }

    pub(in crate::network::conn::egress::credit) fn oldest(
        &self,
        nodes: &Nodes<'_>,
    ) -> Option<Waiting> {
        let zero = Oldest::at(nodes, self.zero);
        let one = Oldest::at(nodes, self.one);
        let two = Oldest::at(nodes, self.two);
        Oldest::available(Oldest::best(Oldest::best(zero, one), two))
    }

    pub(in crate::network::conn::egress::credit) fn eligible(
        &self,
        nodes: &Nodes<'_>,
        shared: credit::Amount,
    ) -> Option<Waiting> {
        let resident = shared.resident();
        let zero = Oldest::eligible(nodes, self.zero, resident);
        let entries = shared.entries();
        let oldest = if entries.is_empty() {
            zero
        } else if entries == egress::Entries::new(1) {
            Oldest::best(zero, Oldest::eligible(nodes, self.one, resident))
        } else {
            let one = Oldest::eligible(nodes, self.one, resident);
            let two = Oldest::eligible(nodes, self.two, resident);
            Oldest::best(Oldest::best(zero, one), two)
        };
        Oldest::available(oldest)
    }

    fn insert_node(&mut self, nodes: &mut Nodes<'_>, index: Index, node: Node) {
        let entries = node.entries;
        nodes.write(index, node);
        let root = Edit::new(nodes).insert(self.get(entries), index);
        nodes.get_mut(root).parent = None;
        self.set(entries, Some(root));
    }
}
const _: () = {
    assert!(std::mem::size_of::<Index>() == std::mem::size_of::<u32>());
    assert!(std::mem::size_of::<Option<Index>>() == std::mem::size_of::<u32>());
    assert!(std::mem::size_of::<Ticket>() == std::mem::size_of::<u32>());
    assert!(std::mem::size_of::<Waiting>() == std::mem::size_of::<u32>());
    assert!(std::mem::size_of::<Oldest>() == std::mem::size_of::<u64>());
    assert!(std::mem::size_of::<Option<Oldest>>() == std::mem::size_of::<u64>());
    assert!(std::mem::size_of::<Node>() == 4 * std::mem::size_of::<u64>());
    assert!(std::mem::size_of::<State>() == 3 * std::mem::size_of::<u32>());
};
