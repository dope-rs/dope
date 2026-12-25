use crate::fiber;
use dope::queue;
use dope_fiber::{
    file::{self, pipe},
    notify,
};
use std::{cell, collections, net, rc};

type Line<T> = cell::RefCell<collections::VecDeque<T>>;

#[derive(Default)]
pub(super) struct Streams {
    /// of the peer, and nobody has taken them
    pub(super) come: Line<file::pipe::Pipe>,
    /// of ours, and they have no number yet
    pub(super) asks: Line<pipe::End>,
    /// a place for one of ours beside those that the peer may open
    pub(super) has_own: bool,
}

#[derive(Default)]
pub(super) struct Mails {
    pub(super) come: Line<Vec<u8>>,
    pub(super) go: Line<Vec<u8>>,
    /// how many wait for a packet, of the whole socket
    pub(super) waits: rc::Rc<cell::Cell<usize>>,
    pub(super) room: cell::Cell<usize>,
}

/// what a connection and the fiber that holds it look at
#[derive(Default)]
pub(super) struct Link {
    pub(super) peer: Option<net::SocketAddr>,
    pub(super) streams: Streams,
    pub(super) mails: Mails,
    pub(super) close: cell::Cell<Option<u32>>,
    pub(super) over: cell::RefCell<Option<fiber::Over>>,
    pub(super) bell: notify::Waker,
    pub(super) news: notify::Notify,
}

impl Link {
    /// says why it is over, to everybody who waits for something of it
    pub(super) fn end(&self, over: fiber::Over) {
        let waits = &self.mails.waits;
        waits.set(waits.get() - self.mails.go.take().len());
        // dropped, they cut their pipes
        self.streams.asks.take();
        self.over.replace(Some(over));
        self.news.notify_waiters();
    }
}

/// a connection; dropped, it is closed with 0, and whoever knew it by an [`rc::Weak`] finds nothing
pub struct Conn(pub(super) rc::Rc<Link>);

impl Drop for Conn {
    fn drop(&mut self) {
        self.close(0);
    }
}

impl Conn {
    /// where the peer was when it came
    pub fn peer(&self) -> Option<net::SocketAddr> {
        self.0.peer
    }

    /// the first code is the one that the peer hears
    pub fn close(&self, code: u32) {
        if self.0.close.get().is_none() {
            self.0.close.set(Some(code));
            self.0.bell.wake();
        }
    }

    /// the next stream of the peer that has said something
    #[dope_fiber::fiber]
    pub async fn accept(&self) -> Result<file::pipe::Pipe, fiber::Over> {
        loop {
            let next = self.0.streams.come.borrow_mut().pop_front();
            if let Some(pipe) = next {
                return Ok(pipe);
            }
            self.wait().await?;
        }
    }

    /// a stream of ours, once the peer allows one more; cut from the start if his take all `S` places
    pub fn open(&self) -> file::pipe::Pipe {
        let (pipe, end) = file::pipe::Pipe::pair();
        let streams = &self.0.streams;
        if streams.has_own && self.0.over.borrow().is_none() {
            streams.asks.borrow_mut().push_back(end);
            self.0.bell.wake();
        }
        pipe
    }

    /// the next datagram of the peer
    #[dope_fiber::fiber]
    pub async fn recv(&self) -> Result<Vec<u8>, fiber::Over> {
        loop {
            let next = self.0.mails.come.borrow_mut().pop_front();
            if let Some(bytes) = next {
                return Ok(bytes);
            }
            self.wait().await?;
        }
    }

    /// the largest datagram that the peer takes and its road carries
    pub fn room(&self) -> usize {
        self.0.mails.room.get()
    }

    /// a datagram that goes with one of the next packets, unless too many of the socket wait
    pub fn send(&self, bytes: Vec<u8>) -> Result<(), queue::Full> {
        use crate::fiber::MAILS;
        let Link { mails, over, .. } = &*self.0;
        if mails.waits.get() == MAILS || over.borrow().is_some() {
            return Err(queue::Full);
        }
        mails.waits.set(mails.waits.get() + 1);
        mails.go.borrow_mut().push_back(bytes);
        self.0.bell.wake();
        Ok(())
    }

    /// why it is over; behind our own `close` once its last packet is with the kernel
    #[dope_fiber::fiber]
    pub async fn closed(&self) -> fiber::Over {
        loop {
            if let Err(over) = self.wait().await {
                return over;
            }
        }
    }

    #[dope_fiber::fiber]
    async fn wait(&self) -> Result<(), fiber::Over> {
        let over = self.0.over.borrow().clone();
        if let Some(over) = over {
            return Err(over);
        }
        self.0.news.notified().await;
        Ok(())
    }
}
