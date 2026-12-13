use crate::reply::{
    self, Progress, order,
    recv::{Accepted, attach, groups},
    usage::amount::Amount,
};
use dope::core::driver::schedule::{app, ready, ready::wake::Address};
use o3::{
    base::cell::region,
    depot::{arena::slab, queue::pool::fair::credit::Cutoff},
};

pub struct Lane<
    's,
    'd,
    D,
    A: Amount,
    E = D,
    K = (),
    const ONE: bool = false,
    const KINDS: usize = 1,
    P = ((), ()),
> {
    pub(in crate::reply) route: reply::Route<'s, 'd, D, A, E, K, ONE, KINDS, P>,
}

impl<D, A: Amount, E, K, const ONE: bool, const KINDS: usize, P> Copy
    for Lane<'_, '_, D, A, E, K, ONE, KINDS, P>
{
}

impl<D, A: Amount, E, K, const ONE: bool, const KINDS: usize, P> Clone
    for Lane<'_, '_, D, A, E, K, ONE, KINDS, P>
{
    fn clone(&self) -> Self {
        *self
    }
}

impl<'s, 'd, D, A: Amount, E, K, const ONE: bool, const KINDS: usize, P>
    Lane<'s, 'd, D, A, E, K, ONE, KINDS, P>
{
    pub fn index(self) -> super::LaneIndex {
        self.route.index().into()
    }

    pub fn bind_retire(self, target: ready::Target<'d>) {
        self.route.data().0.set(Some(target));
        self.route.cancel_wait();
        if self.route.installed().has_work() {
            target.wake();
        }
    }

    pub fn depth(self, token: &region::Token<region::Identity<'d>>) -> order::Depth {
        order::Depth(self.route.depth(token))
    }

    pub fn cutoff(self, token: &region::Token<region::Identity<'d>>) -> Cutoff<'d, P> {
        self.route.cutoff(token)
    }

    pub fn saved_cutoff(
        self,
        cutoff: Cutoff<'d, P>,
        token: &region::Token<region::Identity<'d>>,
    ) -> Cutoff<'d, P> {
        cutoff.live(self.route.installed(), token)
    }

    pub fn live_cutoff(
        self,
        cutoff: Cutoff<'d, P>,
        token: &region::Token<region::Identity<'d>>,
    ) -> Cutoff<'d, P> {
        self.route.live_cutoff(cutoff, token)
    }

    pub fn fail_one<C>(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        cause: C,
    ) -> order::Depth
    where
        E: for<'cause> From<&'cause C>,
    {
        match super::Push::new(self, token).try_failure() {
            Ok(failure) => failure.fail_pop(&cause),
            Err(_) => self.depth(token),
        }
    }

    pub fn fail<C>(
        self,
        work: app::Work<'_, 'd>,
        token: &mut region::Token<region::Identity<'d>>,
        cause: &C,
    ) -> Progress
    where
        E: for<'cause> From<&'cause C>,
    {
        loop {
            let Some(lease) = work.lease() else {
                let depth = self.depth(token);
                return if depth == order::Depth::ZERO {
                    Progress::Complete(depth)
                } else {
                    Progress::Pending(depth)
                };
            };
            if super::Push::new(self, token)
                .fail::<_, order::Depth>(cause)
                .is_none()
            {
                return Progress::Complete(order::Depth::ZERO);
            }
            drop(lease.commit());
        }
    }

    pub fn activate(self) {
        self.route.activate();
    }

    pub fn suspend(self) {
        self.route.deactivate();
    }

    pub fn deactivate(self, _token: &mut region::Token<region::Identity<'d>>) {
        self.route.cancel_wait();
        self.suspend();
    }

    pub fn front_tag<'a>(self, token: &'a region::Token<region::Identity<'d>>) -> Option<&'a K>
    where
        's: 'a,
    {
        self.route.front_tag(token)
    }

    pub fn admission(self) -> Result<(), slab::Vacancy> {
        self.route.admission()
    }

    pub fn try_register(
        self,
        token: &mut super::Gate<'d>,
        issue: &mut region::Token<region::Identity<'d, 1>>,
        accepted: [Accepted; KINDS],
        (tag, wake): (K, Option<Address<'d>>),
    ) -> Result<reply::Response<'s, 'd, D, A, E, K, ONE, KINDS, P>, attach::Error> {
        let grant = self.route.group::<0>()?.reserve(issue)?;
        Ok(super::Receiver(
            grant.register(token, groups::record((tag, accepted, wake))),
        ))
    }

    pub fn reserve<'a, const N: usize>(
        self,
        issue: &'a mut region::Token<region::Identity<'d, 1>>,
    ) -> Result<groups::Reserved<'a, 's, 'd, D, A, E, K, ONE, KINDS, P, N>, attach::Error> {
        self.group::<N>()?.reserve(issue)
    }

    pub fn group<const N: usize>(
        self,
    ) -> Result<groups::Admitted<'s, 'd, D, A, E, K, ONE, KINDS, P, N>, attach::Error> {
        groups::Admitted::try_new(self.route)
    }
}
