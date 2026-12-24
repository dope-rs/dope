use crate::lane;
use dope::{queue, timer};
use dope_fiber::ask;
use dope_manifold::{conn, desk, keep, worker};
use dope_test::play;

/// the place of one question in these tests
pub type Place<'d, U> = (desk::Wait<'d, U, ()>, keep::Plain<ask::Owner>);

pub fn rooms<T>() -> conn::Rooms {
    use std::num::NonZeroU32;
    conn::Rooms::new::<lane::Link<Users, T>>(NonZeroU32::MIN).expect("rooms")
}

pub fn rows<'d, U: Peer, N: worker::Nat, T>(
    ring: &mut queue::Ring<'d, play::Engine>,
    rooms: &'d mut conn::Rooms,
    bed: &'d mut conn::Bed<'d, lane::Link<'d, U, T>, N>,
    host: &mut Host<'d, T>,
    dial: desk::Dial<'d, U>,
) -> conn::Conns<'d, lane::Link<'d, U, T>, N>
where
    Host<'d, T>: desk::Lend<'d, U>,
{
    use dope_manifold::desk::Lend;
    use std::net::SocketAddr;
    let peer = SocketAddr::from(([127, 0, 0, 1], 1));
    let pool: &mut desk::Desk<'d, U> = host.desk();
    let group = pool.group(0).expect("group");
    group.aim(pool, &[(&peer).into()], None);
    rooms.mount(bed, ring, dial, host).expect("lane")
}

pub enum Users {}
pub enum Posts {}
pub enum Feed {}

impl desk::Pool for Users {
    type Query = u8;
    type Reply = u8;
    type Fault = desk::Miss;
    type Pin = u8;
    type Own = ();
    const DEPTH: usize = 4;
    const ENDLESS: bool = false;
    const MOST: u32 = 40;
    const UP: usize = 16;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(1), timer::Span::ms(1000));
    const WARM: bool = false;

    fn most(&query: &u8) -> u32 {
        if query == 0 { 0 } else { Self::MOST }
    }

    fn again(query: &mut u8) {
        *query += 100;
    }
}

impl desk::Pool for Posts {
    type Query = u8;
    type Reply = u8;
    type Fault = desk::Miss;
    type Pin = u8;
    type Own = ();
    const DEPTH: usize = 1;
    const ENDLESS: bool = false;
    const MOST: u32 = 16;
    const UP: usize = 0;
    const RETRY: desk::Retry = Users::RETRY;
    const WARM: bool = true;
}

impl desk::Pool for Feed {
    type Query = u8;
    type Reply = u8;
    type Fault = desk::Miss;
    type Pin = u8;
    type Own = ();
    const DEPTH: usize = 1;
    const ENDLESS: bool = true;
    const MOST: u32 = 0;
    const UP: usize = 0;
    const RETRY: desk::Retry = Users::RETRY;
    const WARM: bool = false;
}

pub trait Peer: desk::Pool<Query = u8, Reply = u8, Pin = u8, Fault = desk::Miss> {
    const SLOT: u32;
}

impl Peer for Users {
    const SLOT: u32 = 1;
}

impl Peer for Posts {
    const SLOT: u32 = 2;
}

impl Peer for Feed {
    const SLOT: u32 = 3;
}

pub struct Host<'d, T> {
    pub test: T,
    pub gate: dope_fiber::Gate<'d>,
    pub users: &'d ask::Port<'d, Users>,
    pub posts: &'d ask::Port<'d, Posts>,
    pub feed: &'d ask::Port<'d, Feed>,
}

impl<T> worker::Host for Host<'_, T> {
    type Log = ();
}

impl<'d, T> dope_fiber::Gated<'d> for Host<'d, T> {
    fn gate(&mut self) -> &mut dope_fiber::Gate<'d> {
        &mut self.gate
    }
}

impl<'d, T> desk::Lend<'d, Users> for Host<'d, T> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Users> {
        self.users.desk(&mut self.gate)
    }
}

impl<'d, T> desk::Lend<'d, Posts> for Host<'d, T> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Posts> {
        self.posts.desk(&mut self.gate)
    }
}

impl<'d, T> desk::Lend<'d, Feed> for Host<'d, T> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Feed> {
        self.feed.desk(&mut self.gate)
    }
}

impl<'d, T> ask::Ports<'d, ask::Port<'d, Users>> for Host<'d, T> {
    fn port(&self) -> &'d ask::Port<'d, Users> {
        self.users
    }
}

impl<'d, T> ask::Ports<'d, ask::Port<'d, Posts>> for Host<'d, T> {
    fn port(&self) -> &'d ask::Port<'d, Posts> {
        self.posts
    }
}

impl<'d, T> ask::Ports<'d, ask::Port<'d, Feed>> for Host<'d, T> {
    fn port(&self) -> &'d ask::Port<'d, Feed> {
        self.feed
    }
}
