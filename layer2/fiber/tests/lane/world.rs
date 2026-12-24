use crate::{lane, stand};
use dope::{random, timer};
use dope_fiber::{ask, place};
use dope_manifold::{conn, io, keep, worker};
use std::{marker, mem, ops, task};

pub struct Talk<'a, W, M: place::Make, S, const N: usize, const TX: usize> {
    who: u32,
    input: Option<M::Input>,
    kind: marker::PhantomData<(&'a M, W, S)>,
}

pub struct Said<O> {
    pub who: u32,
    pub poll: task::Poll<O>,
    pub left: usize,
    pub step: dope_manifold::io::Step,
    pub due: timer::Due,
    pub allocs: usize,
}

pub struct Mail<I, O> {
    next: Option<(u32, I)>,
    turns: Vec<Said<O>>,
    pub fill: usize,
}

impl<'a, 'd, W, M, S, const N: usize, const TX: usize> io::Protocol<'d> for Talk<'a, W, M, S, N, TX>
where
    M: place::Make,
    S: place::Show<M> + Default,
    W: keep::Keep<'d, lane::Host<'d, Mail<M::Input, S::Out>>>
        + ask::Asks<'d, lane::Host<'d, Mail<M::Input, S::Out>>>,
{
    type Host = lane::Host<'d, Mail<M::Input, S::Out>>;
    type Hold = ();
    type Work = (keep::Still<place::Cell<'a, M, N>>, W);
    type Load = &'d [u8];
    type Error = ();
    const RX: usize = 1;
    const TX: usize = TX;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(host: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        let (who, input) = host.test.next.take().expect("client");
        Self {
            who,
            input: Some(input),
            kind: marker::PhantomData,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { host, work, io, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, ()> {
        use dope_fiber::{Lent, Turn};
        use dope_test::alloc::Span;
        use std::mem::take;
        if io.seen.ended {
            return Ok(dope_manifold::io::Step::Close.into());
        }
        let (job, asks) = work.keep();
        let mut job = job.pin();
        if let Some(input) = self.input.take() {
            assert_eq!(io.out.space().spare(), TX);
            job.as_mut().begin(input);
        }
        let span = Span::begin();
        let table = W::table(host);
        use dope_manifold::keep::Use;
        let mut used = Use::Live;
        let time = (io.seen.now, io.seen.wake());
        let lent = Lent::on(io);
        let mut turn = Turn::new(time, lent, &mut host.gate, (&table, asks), &mut used);
        if !turn.io.input.is_empty() {
            turn.io.input.take(1).expect("byte");
        }
        let fill = take(&mut host.test.fill);
        if fill > 0 {
            assert!(turn.io.space.put(&[b'o'; TX][..fill]).is_ok());
        }
        let poll = job.poll(&mut turn, S::default());
        let took = turn.io.input.at();
        let rest = turn.rest();
        io.input.take((took - io.input.at()) as usize);
        asks.back(host);
        let allocs = span.finish().allocs;
        host.test.turns.push(Said {
            who: self.who,
            poll,
            left: io.out.space().spare(),
            due: rest.due,
            step: rest.step,
            allocs,
        });
        Ok(match rest.step {
            dope_manifold::io::Step::Wait => dope_manifold::io::Step::Read.by(rest.due),
            dope_manifold::io::Step::Rest if !io.input.is_empty() => {
                dope_manifold::io::Step::Read.by(rest.due)
            }
            _ => rest,
        })
    }

    fn late(&mut self, work: Option<&mut Self::Work>) -> ops::ControlFlow<()> {
        if work.is_some() {
            ops::ControlFlow::Continue(())
        } else {
            ops::ControlFlow::Break(())
        }
    }
}

pub trait Game {
    type Input<'d>
    where
        Self: 'd;
    type Out;
    type Held<'d>: Default
    where
        Self: 'd;
    type Talk<'d>: io::Protocol<'d, Hold = (), Host = lane::Host<'d, Test<'d, Self>>>
    where
        Self: 'd;
}

pub type Test<'d, G> = Mail<<G as Game>::Input<'d>, <G as Game>::Out>;

type Group<'d, G> = (
    Lanes<'d, Test<'d, G>>,
    conn::Conns<
        'd,
        stand::Kind<<G as Game>::Talk<'d>, 3>,
        worker::After<worker::Zero, Lanes<'d, Test<'d, G>>>,
    >,
);

pub struct World<'r, 'd, G: Game + 'd> {
    pub lab: dope_test::play::Lab<'r, 'd, Group<'d, G>>,
    pub held: &'d G::Held<'d>,
}

pub fn salt() -> random::Salt {
    use dope::random::{Domain, Seed};
    random::Salt::from_seed(&Seed::from_bytes([1; 16]), Domain::new(*b"lanetest", 0))
}

impl<'r, 'd, G: Game + 'd> World<'r, 'd, G> {
    fn open(
        site: dope_test::Site<'r, 'd, Store<G>, dope_test::play::Engine>,
        net: dope_test::play::Net,
    ) -> Self {
        use crate::{
            lane::rows,
            stand::{ZERO, door},
        };
        use dope_fiber::Gate;
        use dope_manifold::{desk::Desk, worker::Worker};
        let dope_test::Site {
            seed,
            ring,
            bell,
            store,
            bed: ((ports, held), ((a, (b, c)), clients)),
        } = site;
        let [first, second, third] = &mut store.lanes;
        let (left, rest) = seed.split();
        let (right, last) = rest.split();
        let gate = Gate::open(&mut store.lease);
        let (users, dial) = Desk::open(left, 1, salt(), ());
        let (posts, other) = Desk::open(right, 1, salt(), ());
        let (feed, listen) = Desk::open(last, 1, salt(), ());
        let ports = ports.write((
            ask::Port::new(&gate, users),
            ask::Port::new(&gate, posts),
            ask::Port::new(&gate, feed),
        ));
        let mut host = lane::Host {
            gate,
            users: &ports.0,
            posts: &ports.1,
            feed: &ports.2,
            test: Mail {
                next: None,
                turns: Vec::new(),
                fill: 0,
            },
        };
        let lanes = (
            rows(ring, first, a, &mut host, dial),
            (
                rows(ring, second, b, &mut host, other),
                rows(ring, third, c, &mut host, listen),
            ),
        );
        let door = door(ring);
        let clients = store.clients.mount(clients, ring, door, &mut host);
        let work = Worker {
            ring,
            bell,
            host,
            kinds: (lanes, clients.expect("clients")),
        };
        let mut world = Self {
            lab: dope_test::play::Lab {
                work,
                net,
                now: ZERO,
            },
            held: held.write(G::Held::default()),
        };
        world.pass();
        world
    }

    pub fn come(&mut self, input: G::Input<'d>) -> u32 {
        let who = (5..=7)
            .find(|&id| self.lab.net.at(id).is_flying(dope_test::play::What::Accept))
            .expect("accept");
        self.lab.net.at(who).come(None);
        self.lab.work.host.test.next = Some((who, input));
        who
    }

    pub fn leave(&mut self, who: u32) {
        self.lab.net.at(who).bytes(b"");
        self.pass();
    }

    pub fn start(&mut self, input: G::Input<'d>) -> u32 {
        let who = self.come(input);
        assert!(self.one(who).poll.is_pending());
        who
    }

    pub fn turn(&mut self, now: timer::Tick) -> &[Said<G::Out>] {
        self.lab.now = now;
        self.lab.work.host.test.turns.clear();
        self.lab.pass();
        &self.lab.work.host.test.turns
    }

    pub fn pass(&mut self) {
        assert!(self.turn(self.lab.now).is_empty(), "unexpected turn");
    }

    pub fn one(&mut self, who: u32) -> Said<G::Out> {
        self.at(who, self.lab.now)
    }

    pub fn at(&mut self, who: u32, now: timer::Tick) -> Said<G::Out> {
        assert_eq!(self.turn(now).len(), 1);
        let said = self.lab.work.host.test.turns.pop().expect("turn");
        assert_eq!(said.who, who);
        said
    }

    pub fn take<U: lane::Peer>(&mut self) -> Vec<(u8, Vec<u8>)> {
        let mut taken = Vec::new();
        if self
            .lab
            .net
            .at(U::SLOT)
            .is_flying(dope_test::play::What::Connect)
        {
            self.lab
                .net
                .at(U::SLOT)
                .done(dope_test::play::What::Connect);
            self.pass();
        }
        while self
            .lab
            .net
            .at(U::SLOT)
            .is_flying(dope_test::play::What::Send)
        {
            let sent = self.lab.net.at(U::SLOT).sent(usize::MAX);
            let mut left = &sent[..];
            while let [query, count, rest @ ..] = left {
                let (note, rest) = rest.split_at((*count).into());
                taken.push((*query, note.to_vec()));
                left = rest;
            }
            assert!(left.is_empty());
            self.pass();
        }
        taken
    }

    pub fn land<U: lane::Peer>(&self, bytes: &[u8], says: &[(usize, Option<u8>)]) {
        use crate::lane::frame;
        self.lab.net.at(U::SLOT).bytes(&frame(bytes, says));
    }

    pub fn fail(&self) {
        use crate::lane::FAIL;
        self.land::<lane::Users>(b"", &[(0, Some(FAIL))]);
    }

    pub fn lose(&self) {
        self.lab
            .net
            .at(<lane::Users as lane::Peer>::SLOT)
            .bytes(b"");
    }

    pub fn clean(&mut self, pin: u8) {
        use crate::lane::MORE;
        let slot = <lane::Users as lane::Peer>::SLOT;
        assert_eq!(self.lab.net.at(slot).sent(usize::MAX), [pin, MORE]);
        self.land::<lane::Users>(b"", &[]);
        self.pass();
    }

    pub fn reply(&mut self, id: u8) {
        assert_eq!(self.take::<lane::Users>(), [(id, vec![])]);
        self.land::<lane::Users>(b"", &[(0, Some(id))]);
    }

    pub fn home<U: lane::Peer>(&self) {
        assert!(
            self.lab
                .net
                .at(U::SLOT)
                .is_flying(dope_test::play::What::Recv),
            "still lent"
        );
    }
}

pub struct Store<G> {
    lanes: [conn::Rooms; 3],
    clients: conn::Rooms,
    lease: dope_fiber::Lease,
    game: marker::PhantomData<G>,
}

type First<'d, T> = conn::Conns<'d, lane::Link<'d, lane::Users, T>, worker::Zero>;
type Next<'d, T> = worker::After<worker::Zero, First<'d, T>>;
type Second<'d, T> = conn::Conns<'d, lane::Link<'d, lane::Posts, T>, Next<'d, T>>;
type Last<'d, T> = worker::After<Next<'d, T>, Second<'d, T>>;
type Lanes<'d, T> = (
    First<'d, T>,
    (
        Second<'d, T>,
        conn::Conns<'d, lane::Link<'d, lane::Feed, T>, Last<'d, T>>,
    ),
);

type Ports<'d> = (
    ask::Port<'d, lane::Users>,
    ask::Port<'d, lane::Posts>,
    ask::Port<'d, lane::Feed>,
);
type Beds<'d, T> = (
    conn::Bed<'d, lane::Link<'d, lane::Users, T>, worker::Zero>,
    (
        conn::Bed<'d, lane::Link<'d, lane::Posts, T>, Next<'d, T>>,
        conn::Bed<'d, lane::Link<'d, lane::Feed, T>, Last<'d, T>>,
    ),
);
type Clients<'d, G> = conn::Bed<
    'd,
    stand::Kind<<G as Game>::Talk<'d>, 3>,
    worker::After<worker::Zero, Lanes<'d, Test<'d, G>>>,
>;

impl<G: Game> dope_test::Stock for Store<G> {
    type Bed<'d>
        = (
        (mem::MaybeUninit<Ports<'d>>, mem::MaybeUninit<G::Held<'d>>),
        (Beds<'d, Test<'d, G>>, Clients<'d, G>),
    )
    where
        Self: 'd;
}

pub fn play<G: Game>(count: u32, test: impl FnOnce(World<'_, '_, G>)) {
    use crate::{lane::rooms, stand::open};
    use std::num::NonZeroU32;
    let count = NonZeroU32::new(count).expect("clients");
    let store = Store::<G> {
        lanes: [(); 3].map(|()| rooms::<Test<G>>()),
        clients: conn::Rooms::new::<stand::Kind<G::Talk<'_>, 3>>(count).expect("rooms"),
        lease: dope_fiber::Lease::take().expect("lease"),
        game: marker::PhantomData,
    };
    open(store, |site, net| test(World::open(site, net)));
}
