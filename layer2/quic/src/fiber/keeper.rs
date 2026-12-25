use crate::fiber::{self, door, mux, talk};
use dope::{queue, timer, wake};
use dope_manifold::{post, worker};
use dope_sys::ring;
use std::marker;

type Log<H> = <H as worker::Host>::Log;
pub(super) type Posts<'d, I, O, N, H, const S: usize, const ROWS: u32> =
    post::Posts<'d, mux::Mux<'d, I, O, Log<H>, S, ROWS>, N, { door::LANDS }>;

/// the socket in the ring, with a host of its own
pub struct Keeper<
    'd,
    I: fiber::Terms,
    O: fiber::Terms,
    N,
    H: worker::Host,
    const S: usize,
    const ROWS: u32,
> {
    pub(super) posts: Posts<'d, I, O, N, H, S, ROWS>,
    pub(super) host: talk::Host<Log<H>>,
    pub(super) program: marker::PhantomData<fn(&mut H)>,
}

impl<'d, I: fiber::Terms, O: fiber::Terms, N, H: worker::Host, const S: usize, const ROWS: u32>
    worker::Wide for Keeper<'d, I, O, N, H, S, ROWS>
{
    type Own = Keeper<'d, I, O, worker::Zero, H, S, ROWS>;
    const WIDTH: u8 = Posts::<'d, I, O, N, H, S, ROWS>::WIDTH;
    const BELLS: wake::Size = Posts::<'d, I, O, N, H, S, ROWS>::BELLS;
    const NEED: u32 = Posts::<'d, I, O, N, H, S, ROWS>::NEED;
}

impl<'d, I, O, N, H, const S: usize, const ROWS: u32> worker::Kinds<'d, N>
    for Keeper<'d, I, O, N, H, S, ROWS>
where
    I: fiber::Terms,
    O: fiber::Terms,
    N: worker::Nat,
    H: worker::Host,
{
    type Host = H;

    fn land<K: ring::raw::Kernel>(
        &mut self,
        batch: &mut queue::Batch<'_, 'd, queue::Three, K>,
        now: timer::Tick,
        _: &mut H,
        bell: &'d wake::Bell,
    ) -> worker::Run {
        self.posts.land(batch, now, &mut self.host, bell)
    }

    fn wake<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        _: &mut H,
        ring: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        self.posts.wake(now, &mut self.host, ring, bell);
    }

    fn sweep<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        _: &mut H,
        ring: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        self.posts.sweep(now, &mut self.host, ring, bell);
    }

    fn admit<K: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        _: &mut H,
        ring: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        self.posts.admit(now, &mut self.host, ring, bell);
    }

    fn rest(&mut self, now: timer::Tick, _: &mut H) -> timer::Due {
        self.posts.rest(now, &mut self.host)
    }
}
