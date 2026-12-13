use crate::reply::{
    self, Response, layout,
    recv::{Accepted, attach},
    retain::Wake,
    store::{Arena, Lane, Pending, Receiver, State, Storage},
    usage::amount::Amount,
};
use dope::core::driver::schedule::ready::wake::Address;
use o3::{
    alloc,
    base::cell::region,
    depot::queue::{
        links,
        pool::fair::{
            self,
            credit::{self, Members},
        },
    },
    mem::{self, Return, credit::fair::Cause, lease::Open, slot},
};
use std::mem::MaybeUninit;

type Gate<'d, const ID: u8 = 0> = region::Token<region::Identity<'d, ID>>;
type Selected<'q, 'd, R, Q, S> = Result<Option<(R, fair::Permit<'q, 'd, Q, S>)>, Cause<usize>>;

pub struct Scoped<'d, P, const ONE: bool> {
    layout: layout::Layout<ONE>,
    scope: links::raw::Scope<'d, P>,
}

impl<'d, P, const ONE: bool> Scoped<'d, P, ONE> {
    pub fn plan<N>(
        layout: layout::Layout<ONE>,
        seed: region::Seed<'d, P, N>,
    ) -> (Self, links::raw::Plan<'d, P>) {
        let (scope, plan) = links::raw::Scope::new(layout.lane_count(), seed);
        (Self { layout, scope }, plan)
    }

    pub fn try_arena<D, A: Amount, E, K, const KINDS: usize>(
        self,
        issue: &Gate<'d, 1>,
    ) -> Result<Arena<'d, D, A, E, K, ONE, KINDS, P>, alloc::Error> {
        Storage::try_new(self.layout)?.bind(issue, self.scope)
    }
}

pub struct Admitted<
    's,
    'd,
    D,
    A: Amount,
    E,
    K,
    const ONE: bool,
    const KINDS: usize,
    P,
    const N: usize,
>(
    credit::Admitted<
        's,
        'd,
        P,
        reply::Record<'d, E, K, KINDS>,
        Wake<'d>,
        N,
        reply::Items<D, A, ONE>,
    >,
);

struct Notify<G> {
    grant: G,
}

type Charge<'g, 's, 'd, P, T, const N: usize, I> =
    mem::Lease<Notify<credit::Grant<'g, 's, 'd, P, T, Wake<'d>, N, I>>, Open>;

impl<'d, P, T, const N: usize, I> Return
    for Notify<credit::Grant<'_, '_, 'd, P, T, Wake<'d>, N, I>>
{
    type Item = ();

    fn return_item(self, (): ()) {
        let wake = self.grant.route().data();
        drop(self.grant);
        wake.return_item(());
    }
}

pub struct Reserved<
    'g,
    's,
    'd,
    D,
    A: Amount,
    E,
    K,
    const ONE: bool,
    const KINDS: usize,
    P,
    const N: usize,
>(Charge<'g, 's, 'd, P, reply::Record<'d, E, K, KINDS>, N, reply::Items<D, A, ONE>>);

impl<'s, 'd, D, A: Amount, E, K, const ONE: bool, const KINDS: usize, P, const N: usize>
    Admitted<'s, 'd, D, A, E, K, ONE, KINDS, P, N>
{
    pub(in crate::reply) fn try_new(
        route: reply::Route<'s, 'd, D, A, E, K, ONE, KINDS, P>,
    ) -> Result<Self, attach::Error> {
        Ok(Self(route.group::<N>()?))
    }

    pub fn reserve<'g>(
        &self,
        issue: &'g mut Gate<'d, 1>,
    ) -> Result<Reserved<'g, 's, 'd, D, A, E, K, ONE, KINDS, P, N>, attach::Error> {
        let grant = self.0.reserve(issue)?;
        Ok(Reserved(mem::Lease::open(Notify { grant }, ())))
    }
}

pub(in crate::reply) fn record<'d, E, K, const KINDS: usize>(
    (tag, accepted, wake): (K, [Accepted; KINDS], Option<Address<'d>>),
) -> reply::Record<'d, E, K, KINDS> {
    credit::Record::new(tag, State::new(wake), accepted.map(Some))
}

impl<'s, 'd, D, A: Amount, E, K, const ONE: bool, const KINDS: usize, P, const N: usize>
    Reserved<'_, 's, 'd, D, A, E, K, ONE, KINDS, P, N>
{
    pub fn publish<'o, I: DoubleEndedIterator<Item = K>>(
        self,
        token: &mut Gate<'d>,
        output: &'o mut MaybeUninit<reply::Receipt<'s, 'd, D, A, E, K, ONE, KINDS, P, N>>,
        (commands, accepted): (Members<I, N>, [Accepted; KINDS]),
        terminal: (K, [Accepted; KINDS], Option<Address<'d>>),
    ) -> slot::Occupied<'o, reply::Receipt<'s, 'd, D, A, E, K, ONE, KINDS, P, N>> {
        self.0.into_parts().0.grant.publish(
            token,
            output,
            (commands, accepted.map(Some)),
            record(terminal),
        )
    }

    pub fn publish_into<I: DoubleEndedIterator<Item = K>>(
        self,
        token: &mut Gate<'d>,
        output: &mut Pending<&'s Arena<'d, D, A, E, K, ONE, KINDS, P>, N>,
        (commands, accepted): (Members<I, N>, [Accepted; KINDS]),
        terminal: (K, [Accepted; KINDS], Option<Address<'d>>),
    ) {
        self.0.into_parts().0.grant.publish_into(
            token,
            &mut output.0,
            (commands, accepted.map(Some)),
            record(terminal),
        );
    }
}

pub struct Ready<'g, 's, 'd, D, A: Amount, E, K, const ONE: bool, const KINDS: usize, P>(
    pub(in crate::reply)  credit::Available<
        'g,
        's,
        'd,
        P,
        reply::Record<'d, E, K, KINDS>,
        Wake<'d>,
        reply::Items<D, A, ONE>,
    >,
);

pub struct Registration<
    'g,
    's,
    'd,
    D,
    A: Amount,
    E,
    K,
    const ONE: bool,
    const KINDS: usize,
    P,
    const APPROVED: bool = true,
>(
    credit::Permission<
        'g,
        's,
        'd,
        P,
        reply::Record<'d, E, K, KINDS>,
        Wake<'d>,
        reply::Items<D, A, ONE>,
        APPROVED,
    >,
);

impl<'g, 's, 'd, D, A: Amount, E, K, const ONE: bool, const KINDS: usize, P>
    Ready<'g, 's, 'd, D, A, E, K, ONE, KINDS, P>
{
    pub fn probe(
        self,
        key: links::raw::Key<'d, P>,
    ) -> Result<Registration<'g, 's, 'd, D, A, E, K, ONE, KINDS, P>, Self> {
        self.0.probe(key).map(Registration).map_err(Self)
    }

    pub fn select<'q, Q, S>(
        self,
        peers: &'q credit::Peers<'d, P, Q, S>,
    ) -> Selected<'q, 'd, Registration<'g, 's, 'd, D, A, E, K, ONE, KINDS, P>, Q, S> {
        Ok(self
            .0
            .select(peers)?
            .map(|(grant, permit)| (Registration(grant), permit)))
    }
}

impl<'g, 's, 'd, D, A: Amount, E, K, const ONE: bool, const KINDS: usize, P>
    Registration<'g, 's, 'd, D, A, E, K, ONE, KINDS, P>
{
    pub fn cancel(self) -> Ready<'g, 's, 'd, D, A, E, K, ONE, KINDS, P> {
        Ready(self.0.cancel())
    }

    pub fn register(
        self,
        token: &mut Gate<'d>,
        accepted: [Accepted; KINDS],
        (tag, wake): (K, Option<Address<'d>>),
    ) -> Response<'s, 'd, D, A, E, K, ONE, KINDS, P> {
        Receiver(
            self.0
                .commit()
                .register(token, record((tag, accepted, wake))),
        )
    }
}

impl<'g, 's, 'd, D, A: Amount, E, K, const ONE: bool, const KINDS: usize, P>
    Registration<'g, 's, 'd, D, A, E, K, ONE, KINDS, P, false>
{
    pub fn new(lane: Lane<'s, 'd, D, A, E, K, ONE, KINDS, P>, issue: &'g mut Gate<'d, 1>) -> Self {
        Self(credit::Permission::new(lane.route, issue))
    }
}

impl<'s, 'd, D, A: Amount, E, K, const ONE: bool, const KINDS: usize, P, const APPROVED: bool>
    Registration<'_, 's, 'd, D, A, E, K, ONE, KINDS, P, APPROVED>
{
    pub fn key(&self) -> links::raw::Key<'d, P> {
        self.0.key()
    }

    pub fn try_register(
        self,
        token: &mut Gate<'d>,
        accepted: [Accepted; KINDS],
        (tag, wake): (K, Option<Address<'d>>),
    ) -> Result<Response<'s, 'd, D, A, E, K, ONE, KINDS, P>, attach::Error> {
        let grant = self.0.try_commit()?;
        Ok(Receiver(
            grant.register(token, record((tag, accepted, wake))),
        ))
    }
}
