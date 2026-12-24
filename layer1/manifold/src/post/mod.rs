use crate::{conn, io, keep};
use dope::{queue, timer};
use dope_sys::{ring, socket::addr};
use std::marker;

mod bed;
mod mail;
mod posts;
mod rooms;
mod state;
mod wire;
pub use bed::Bed;
pub use posts::Posts;
pub use rooms::Rooms;
pub use wire::Wire;

type Page<'d> = queue::Loan<'d, (), queue::Page<'d>>;

type Leaf<'d, N> = queue::Loan<'d, conn::Gate<N>, queue::Page<'d>>;
type Letter<'d, N> = (addr::Internet, Leaf<'d, N>);
type Group<'d, N> = queue::Group<'d, conn::Gate<N>>;
type Send<'d, N> = queue::Loan<'d, conn::At<N>, Group<'d, N>>;

pub struct Packet<'a, 'd> {
    pub from: addr::Internet,
    page: &'a mut queue::Page<'d>,
}

/// the right to one send
#[must_use]
pub struct Right<B>(marker::PhantomData<fn(B) -> B>);

/// a page that is being sent or kept: `take` it back, or `drop` it
#[derive(Debug, Eq, PartialEq)]
#[must_use]
pub struct Held(u32);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Way {
    pub to: addr::Internet,
    pub flow: u32,
}

pub struct Refused<'a> {
    pub owner: u32,
    pub held: &'a Held,
    pub why: ring::Packet,
}

impl Packet<'_, '_> {
    pub fn bytes(&mut self) -> &mut [u8] {
        self.page.input().rest()
    }

    pub fn skip(&mut self, count: usize) {
        let mut input = self.page.input();
        let count = count.min(input.get_mut().len());
        input.take(count);
    }

    pub fn lead<const H: usize>(&mut self, head: &[u8; H]) -> Result<(), queue::Full> {
        const {
            use dope_sys::ring::HEAD;
            assert!(H <= HEAD);
        }
        self.page.prepend(head)
    }
}

/// the protocol of one datagram socket
pub trait Courier<'d>: Sized {
    type Host;
    type Work: keep::Keep<'d, Self::Host>;
    const RX: usize;
    const TX: usize;
    const UNITS: u32;

    fn packet<M: Post<'d>>(
        &mut self,
        work: &mut Self::Work,
        host: &mut Self::Host,
        packet: &mut Packet<'_, 'd>,
        wire: &mut Wire<'d, M>,
    ) -> Option<Way>;

    fn turn<M: Post<'d>>(
        &mut self,
        _: &mut Self::Work,
        _: &mut Self::Host,
        _: &mut Wire<'d, M>,
    ) -> Result<(), io::Step> {
        Ok(())
    }

    fn due(&self, _: &Self::Work) -> timer::Due {
        timer::Due::NONE
    }

    /// where its peers stand in the worker's purse; while that is short it gets a turn in each pass
    fn ranks(&self) -> conn::Ranks<'d> {
        conn::Ranks::NONE
    }

    fn refused(&mut self, _: &mut Self::Work, _: &mut Self::Host, _: Refused<'_>) {}
}

/// the way out of a datagram socket
pub trait Post<'d> {
    /// brand of a running turn: its rights are good in no other
    type Turn;

    /// a place for one packet to `to`, sent when it is written; empty while no send is free
    fn space(&mut self, to: addr::Internet) -> queue::Space<'_>;
    fn right(&mut self) -> Result<Right<Self::Turn>, queue::Full>;
    fn back(&mut self, right: Right<Self::Turn>);
    fn blank(&mut self) -> Result<Page<'d>, queue::Full>;
    fn free(&mut self, page: Page<'d>);
    fn send(&mut self, right: Right<Self::Turn>, page: Page<'d>, way: Way) -> Held;
    fn keep(&mut self, page: Page<'d>) -> Held;
    fn take(&mut self, held: Held) -> Result<Page<'d>, Held>;
    fn edit(&mut self, held: &Held) -> Option<&mut queue::Page<'d>>;
    fn drop(&mut self, held: Held);
    fn left(&self) -> u32;
}
