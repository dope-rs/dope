use crate::fiber::board;
use dope::queue;
use dope_fiber::notify;
use dope_manifold::post;
use dope_sys::socket::addr;
use std::{cell, collections, net, rc};

#[derive(Default)]
pub(super) struct Road {
    line: cell::RefCell<collections::VecDeque<Vec<u8>>>,
    news: notify::Notify,
}

/// as long as it is held, the packets for one peer come here and not to the socket; QUIC sees no other road
pub struct Detour {
    board: rc::Rc<board::Board>,
    peer: net::SocketAddr,
    road: rc::Rc<Road>,
}

impl Detour {
    pub(super) fn new(board: rc::Rc<board::Board>, peer: net::SocketAddr) -> Self {
        let road = rc::Rc::<Road>::default();
        board.roads.borrow_mut().push((peer, road.clone()));
        Self { board, peer, road }
    }

    /// a packet that QUIC has for the peer
    #[dope_fiber::fiber]
    pub async fn next(&self) -> Vec<u8> {
        loop {
            let next = self.road.line.borrow_mut().pop_front();
            if let Some(packet) = next {
                return packet;
            }
            self.road.news.notified().await;
        }
    }

    /// a packet of the peer, heard as if it had come to the socket; now or never
    pub fn give(&self, packet: &[u8]) -> Result<(), queue::Full> {
        self.board.given.put((self.peer, packet.to_vec()))?;
        self.board.bell.wake();
        Ok(())
    }
}

impl Drop for Detour {
    fn drop(&mut self) {
        let mut roads = self.board.roads.borrow_mut();
        roads.retain(|road| !rc::Rc::ptr_eq(&road.1, &self.road));
    }
}

/// the way out of the socket, with the detours that stand
pub(super) struct Roads<'m, M> {
    pub(super) mail: &'m mut M,
    pub(super) board: &'m board::Board,
}

impl<'m, M> Roads<'m, M> {
    /// the same wire with the detours in front of it; its units go back afterwards
    pub(super) fn wrap<'d>(
        wire: &'m mut post::Wire<'d, M>,
        board: &'m board::Board,
    ) -> post::Wire<'d, Self> {
        use dope_manifold::io::{Pass, Units};
        use std::mem::replace;
        let Pass {
            now,
            bell,
            bells,
            purse,
        } = wire.pass;
        post::Wire {
            pass: Pass {
                now,
                bell,
                bells,
                purse,
            },
            units: replace(&mut wire.units, Units::new(0)),
            out: Self {
                mail: &mut wire.out,
                board,
            },
        }
    }
}

type Page<'d> = queue::Loan<'d, (), queue::Page<'d>>;

impl<'d, M: post::Post<'d>> post::Post<'d> for Roads<'_, M> {
    type Turn = M::Turn;

    fn space(&mut self, to: addr::Internet) -> queue::Space<'_> {
        self.mail.space(to)
    }

    fn right(&mut self) -> Result<post::Right<Self::Turn>, queue::Full> {
        self.mail.right()
    }

    fn back(&mut self, right: post::Right<Self::Turn>) {
        self.mail.back(right);
    }

    fn blank(&mut self) -> Result<Page<'d>, queue::Full> {
        self.mail.blank()
    }

    fn free(&mut self, page: Page<'d>) {
        self.mail.free(page);
    }

    fn send(
        &mut self,
        right: post::Right<Self::Turn>,
        page: Page<'d>,
        way: post::Way,
    ) -> post::Held {
        use crate::fiber::MAILS;
        let roads = self.board.roads.borrow();
        let to = way.to.into_std();
        let Some((_, road)) = roads.iter().find(|road| road.0 == to) else {
            return self.mail.send(right, page, way);
        };
        let mut line = road.line.borrow_mut();
        // lost as on any road if its fiber does not follow
        if line.len() < MAILS {
            line.push_back(page.rest().to_vec());
            road.news.notify_waiters();
        }
        self.mail.back(right);
        self.mail.keep(page)
    }

    fn keep(&mut self, page: Page<'d>) -> post::Held {
        self.mail.keep(page)
    }

    fn take(&mut self, held: post::Held) -> Result<Page<'d>, post::Held> {
        self.mail.take(held)
    }

    fn edit(&mut self, held: &post::Held) -> Option<&mut queue::Page<'d>> {
        self.mail.edit(held)
    }

    fn drop(&mut self, held: post::Held) {
        self.mail.drop(held);
    }

    fn left(&self) -> u32 {
        self.mail.left()
    }
}
