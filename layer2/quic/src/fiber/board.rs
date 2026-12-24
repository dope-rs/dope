use crate::fiber::{self, conn, detour, dial};
use dope::queue;
use dope_fiber::notify;
use std::{cell, collections, net, rc};

type Packet = (net::SocketAddr, Vec<u8>);

/// packets that wait, `MAILS` at most
#[derive(Default)]
pub(super) struct Mail(cell::RefCell<collections::VecDeque<Packet>>);

impl Mail {
    pub(super) fn put(&self, packet: Packet) -> Result<(), queue::Full> {
        use crate::fiber::MAILS;
        let mut line = self.0.borrow_mut();
        if line.len() == MAILS {
            return Err(queue::Full);
        }
        line.push_back(packet);
        Ok(())
    }

    pub(super) fn next(&self) -> Option<Packet> {
        self.0.borrow_mut().pop_front()
    }
}

/// what comes to a socket and waits for its fibers
#[derive(Default)]
pub(super) struct Come {
    pub(super) guests: cell::RefCell<collections::VecDeque<fiber::Conn>>,
    pub(super) door: notify::Notify,
    /// what is not QUIC
    pub(super) others: Mail,
    pub(super) news: notify::Notify,
}

/// connections that we ask for
#[derive(Default)]
struct Calls {
    open: cell::RefCell<Vec<rc::Rc<dial::Call>>>,
    /// begun, and nobody waits for them any more
    quits: cell::RefCell<Vec<u32>>,
}

type Road = (net::SocketAddr, rc::Rc<detour::Road>);

/// what the socket in the ring and its handles look at
pub(super) struct Board {
    pub(super) local: net::SocketAddr,
    pub(super) come: Come,
    calls: Calls,
    pub(super) go: Mail,
    /// what came by another road
    pub(super) given: Mail,
    pub(super) roads: cell::RefCell<Vec<Road>>,
    /// closed by us, and not told before their last packet is with the kernel
    pub(super) parting: cell::RefCell<Vec<rc::Rc<conn::Link>>>,
    pub(super) bell: notify::Waker,
}

impl Board {
    pub(super) fn new(local: net::SocketAddr) -> Self {
        Self {
            local,
            come: Come::default(),
            calls: Calls::default(),
            go: Mail::default(),
            given: Mail::default(),
            roads: cell::RefCell::default(),
            parting: cell::RefCell::default(),
            bell: notify::Waker::new(),
        }
    }

    pub(super) fn call(&self, call: rc::Rc<dial::Call>) {
        self.calls.open.borrow_mut().push(call);
        self.bell.wake();
    }

    /// nobody waits for this call any more
    pub(super) fn quit(&self, call: &rc::Rc<dial::Call>) {
        let mut open = self.calls.open.borrow_mut();
        let at = open.iter().position(|other| rc::Rc::ptr_eq(other, call));
        if let Some(at) = at {
            let call = open.swap_remove(at);
            self.calls.quits.borrow_mut().extend(call.number.get());
            self.bell.wake();
        }
    }

    /// calls that have not begun
    pub(super) fn fresh(&self) -> Vec<rc::Rc<dial::Call>> {
        let open = self.calls.open.borrow();
        let fresh = open.iter().filter(|call| call.number.get().is_none());
        fresh.cloned().collect()
    }

    pub(super) fn quits(&self) -> Vec<u32> {
        self.calls.quits.take()
    }

    /// to whoever waits for this call; if nobody does, a connection is closed
    pub(super) fn answer(&self, number: u32, end: Result<fiber::Conn, fiber::Over>) {
        let mut open = self.calls.open.borrow_mut();
        let at = open
            .iter()
            .position(|call| call.number.get() == Some(number));
        if let Some(at) = at {
            open.swap_remove(at).end(end);
        }
    }
}
