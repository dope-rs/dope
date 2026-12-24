use crate::{
    conn::{self, life, seat},
    io, log, worker,
};
use dope::{queue, timer, wake};
use dope_sys::ring;
use o3::proof::outcome;

pub trait Door<'d, P: io::Protocol<'d>>: Sized {
    type Log: log::Log;
    type Pass;
    const NEED: u32;
    const MORE: u32;
    const DIAL: bool = false;
    fn depth(rows: u32) -> u32 {
        rows
    }
    fn reserve(_: &mut P::Host, _: u32) {}
    /// what the rows may hold; none for those that we dial, which are no strangers
    fn ranks(&self, _: u32) -> conn::Ranks<'d> {
        conn::Ranks::NONE
    }
    /// how many of them may be here if each has a seat for good
    fn most(&self, rows: u32) -> u32 {
        rows
    }
    /// what they may cause together, if there are fewer seats than rows; nobody counts those that we dial
    fn house(&self, _: u32, _: usize) -> Option<Box<life::House>> {
        None
    }
    fn expire(_: &P::Hold, _: &mut P::Host, _: timer::Tick) {}
    fn back<F: queue::Field>(
        _: &P::Hold,
        _: &mut P::Host,
        _: &queue::Lane<'d, F, queue::Page<'d>>,
        _: &mut seat::Rx<'d, F>,
    ) {
    }
    fn lend<F>(_: &P::Hold, _: &mut P::Host, _: &mut seat::Rx<'d, F>) {}
    /// handles a completion of its own lanes
    fn land<K: conn::Kind<'d, Protocol = P, Door = Self>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        event: worker::Other<'_, 'd>,
        now: timer::Tick,
        host: &mut P::Host,
        bell: &'d wake::Bell,
    ) -> Result<(), outcome::Dry>;
    fn admit<K: conn::Kind<'d, Protocol = P, Door = Self>, N: worker::Nat, R: ring::raw::Kernel>(
        conns: &mut conn::Conns<'d, K, N>,
        now: timer::Tick,
        host: &mut P::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    );
    fn call<K: conn::Kind<'d, Protocol = P, Door = Self>, N: worker::Nat, R: ring::raw::Kernel>(
        _: &mut conn::Conns<'d, K, N>,
        _: timer::Tick,
        _: &mut P::Host,
        _: &mut queue::Ring<'d, R>,
        _: &'d wake::Bell,
    ) {
    }
    fn rest<K: conn::Kind<'d, Protocol = P, Door = Self>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        now: timer::Tick,
        host: &mut P::Host,
    ) -> timer::Due;
    fn make(&mut self, host: &mut P::Host) -> P::Hold;
    fn end(
        &mut self,
        pass: Self::Pass,
        hold: &mut P::Hold,
        host: &mut P::Host,
        cause: &io::Cause<P::Error>,
        now: timer::Tick,
    );
}
