use crate::reply::{
    self, order,
    store::{Arena, Gate, Read, Replies},
    usage::{ValueAmount, amount::Amount},
};
use dope::core::driver::schedule::ready::wake::Address;
use o3::{
    depot::queue::{links, pool::fair::credit},
    mem::{Return, rc},
};
use std::task::Poll;

pub struct Receiver<R: Replies>(pub(in crate::reply) R::Receipt<0>);

impl<'s, 'd, D, A: Amount, E, K, const ONE: bool, const KINDS: usize, P>
    From<reply::Receipt<'s, 'd, D, A, E, K, ONE, KINDS, P>>
    for Receiver<&'s Arena<'d, D, A, E, K, ONE, KINDS, P>>
{
    fn from(receipt: reply::Receipt<'s, 'd, D, A, E, K, ONE, KINDS, P>) -> Self {
        Self(receipt)
    }
}

impl<'d, D, A: Amount, E, K, const ONE: bool, const KINDS: usize, P>
    Receiver<&Arena<'d, D, A, E, K, ONE, KINDS, P>>
{
    pub fn retire_order(self, token: &Gate<'d>) -> order::State {
        let linked = self.0.is_linked(token);
        self.retire();
        if linked {
            order::State::Linked
        } else {
            order::State::Detached
        }
    }

    pub fn retire(self) {
        let lane = self.0.route();
        self.0.defer();
        lane.data().return_item(());
    }

    pub fn retire_in(self, token: &mut Gate<'d>) -> Option<links::raw::Key<'d, P>> {
        let lane = self.0.route();
        let released =
            Arena::<'d, D, A, E, K, ONE, KINDS, P>::settle::<false>(self.0.retire(token));
        if released.is_none() {
            lane.data().return_item(());
        }
        released
    }
}

impl<'s, 'd, D, A: ValueAmount, E, K, const KINDS: usize, P>
    Receiver<&'s Arena<'d, D, A, E, K, true, KINDS, P>>
{
    pub fn poll_node<F: From<E> + From<rc::Error>>(
        &self,
        token: &mut Gate<'d>,
        wake: Option<Address<'d>>,
    ) -> Poll<Read<'s, 'd, D, A, F>> {
        let (state, _, mut queue) = match self.0.try_done(token) {
            Ok(parts) => parts,
            Err(state) => return state.wait(wake),
        };
        let _ = state.result(&mut queue)?;
        Poll::Ready(
            queue
                .front()
                .map(credit::Front::try_hold)
                .transpose()
                .map_err(F::from),
        )
    }
}

impl<'d, D, A: Amount, K, const KINDS: usize, P> Receiver<&Arena<'d, D, A, D, K, false, KINDS, P>> {
    pub fn poll_next(&self, token: &mut Gate<'d>, wake: Option<Address<'d>>) -> Poll<Option<D>> {
        let (state, _, queue) = self.0.observe(token);
        match queue.into_front() {
            Ok(front) => Poll::Ready(Some(front.pop::<true>())),
            Err(mut queue) => state.end(&mut queue, wake).map(Result::err),
        }
    }
}

impl<'d, D, A: Amount, E, K, P> Receiver<&Arena<'d, D, A, E, K, false, 1, P>> {
    pub fn poll_unit(
        &self,
        token: &mut Gate<'d>,
        wake: Option<Address<'d>>,
    ) -> Poll<Result<(), E>> {
        let (state, _, mut queue) = self.0.observe(token);
        state.end(&mut queue, wake).map(|result| result.map(drop))
    }
}
