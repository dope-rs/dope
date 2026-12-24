use dope::{queue, timer};
use dope_fiber::{Service as _, ask, mutex, resource, time};
use dope_manifold::{
    conn, desk,
    io::{self, layer},
    keep, log, worker,
};
use dope_sys::{kernel, ring};
use dope_test::play;
use std::{cell, collections, convert, fmt, marker, mem, net, num, pin, task};

thread_local! {
    /// of each connection of this thread, whether it was given settings of a TLS
    static SIDES: cell::RefCell<Vec<bool>> = const { cell::RefCell::new(Vec::new()) };
}

const ASIDE: u8 = 9;

struct Echo;

impl desk::Pool for Echo {
    type Query = u8;
    type Reply = u8;
    type Fault = Bad;
    type Pin = convert::Infallible;
    type Own = ();
    const DEPTH: usize = 2;
    const ENDLESS: bool = false;
    const MOST: u32 = 0;
    const UP: usize = 0;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(1), timer::Span::ms(1000));
    const WARM: bool = false;
}

struct Link<'d, H, I, T> {
    tags: collections::VecDeque<desk::Tag<'d, Echo>>,
    peer: marker::PhantomData<(H, I, T)>,
}

impl<'d, H, I, T: layer::Client> io::Protocol<'d> for Link<'d, H, I, T>
where
    H: layer::Lend<'d, Echo, T, I>,
{
    type Host = H;
    type Hold = desk::Lane<'d, Echo>;
    type Work = desk::Wait<'d, Echo, I>;
    type Load = &'d [u8];
    type Error = ();
    const RX: usize = 16;
    const TX: usize = 16;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(host: &mut H, _: &mut Self::Hold, _: io::Origin) -> Self {
        SIDES.with_borrow_mut(|sides| sides.push(host.side().is_some()));
        Self {
            tags: collections::VecDeque::new(),
            peer: marker::PhantomData,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            hold,
            host,
            work,
            io,
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, ()> {
        use dope_manifold::{
            desk::{Look, Next},
            io::Step,
        };
        let work = work.keep();
        let pool = host.desk();
        let wake = io.seen.wake();
        let mut space = io.out.space();
        while let Some(&mut [byte]) = io.input.take(1) {
            self.tags.pop_front().ok_or(())?.done(pool, byte);
        }
        if let Look::Done(answer, busy) = work.look(pool) {
            let reply = *answer;
            busy.end();
            let tag = self.tags.pop_front().ok_or(())?;
            tag.done(pool, reply.map_err(|_fault| ())?);
        }
        while !matches!(work.look(pool), Look::Busy(_))
            && let Some(Next::Query(pull)) = hold.pull(pool, wake)
        {
            let (tag, query) = pull.mark(usize::MAX);
            self.tags.push_back(tag);
            if query != ASIDE {
                space.put(&[query]).map_err(|_full| ())?;
                continue;
            }
            assert_eq!(hold.serves(pool), 0);
            let group = pool.group(1).ok_or(())?;
            let Look::Idle(idle) = work.look(pool) else {
                return Err(());
            };
            idle.at(group).ask(pool, wake, 4);
        }
        if let Look::Busy(_) = work.look(pool) {
            return Ok(Step::Wait.into());
        }
        Ok(Step::Rest.into())
    }
}

impl<'d, H, I, T: layer::Client> layer::Secure<'d, T::Side> for Link<'d, H, I, T>
where
    H: layer::Lend<'d, Echo, T, I>,
{
    fn tls(host: &mut H, _: &mut Self::Hold, _: u8) -> Option<T::Side> {
        host.side()
    }
}

impl<'d, H, I, T: layer::Client> desk::Carry<'d, Echo> for Link<'d, H, I, T>
where
    H: layer::Lend<'d, Echo, T, I>,
{
    fn blame(_: io::Cause<&()>) -> Bad {
        Bad::Miss(desk::Miss::Lost)
    }
}

impl<H, I, T> io::Pace for Link<'_, H, I, T> {
    const READ: timer::Span = timer::Span::NEVER;
    const WAIT: timer::Span = timer::Span::NEVER;
    const SEND: timer::Span = timer::Span::NEVER;
    const SHUT: Option<timer::Span> = None;
    const UNITS: u32 = 4;
}

impl<'d, H, I, T: layer::Client> conn::Kind<'d> for Link<'d, H, I, T>
where
    H: layer::Lend<'d, Echo, T, I>,
{
    type Protocol = T::Wire<'d, Echo, Self>;
    type Intake = conn::Own<4>;
    type Pace = Self;
    type Door = desk::Dial<'d, Echo, I>;
    const BESIDE: bool = true;
}

#[derive(Clone, Copy)]
struct Base(ask::Handle<Echo>);

impl From<ask::Handle<Echo>> for Base {
    fn from(handle: ask::Handle<Echo>) -> Self {
        Self(handle)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Bad {
    Miss(desk::Miss),
    Dns(dope_dns::Fault),
    Full(usize),
    Late,
}

impl fmt::Display for Bad {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl From<desk::Miss> for Bad {
    fn from(miss: desk::Miss) -> Self {
        Self::Miss(miss)
    }
}

impl From<layer::Fault> for Bad {
    fn from(_: layer::Fault) -> Self {
        Self::Late
    }
}

impl From<dope_dns::Fault> for Bad {
    fn from(fault: dope_dns::Fault) -> Self {
        Self::Dns(fault)
    }
}

impl From<ask::Full> for Bad {
    fn from(full: ask::Full) -> Self {
        Self::Full(full.0)
    }
}

impl From<time::Elapsed> for Bad {
    fn from(_: time::Elapsed) -> Self {
        Self::Late
    }
}

#[derive(Debug)]
enum Open {
    Native(kernel::Error),
    Resolve(dope::Parse),
    Name,
}

impl fmt::Display for Open {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Native(cause) => cause.fmt(f),
            Self::Resolve(cause) => write!(f, "{cause:?}"),
            Self::Name => f.write_str("missing address"),
        }
    }
}

impl From<dope::Parse> for Open {
    fn from(cause: dope::Parse) -> Self {
        Self::Resolve(cause)
    }
}

impl From<kernel::Error> for Open {
    fn from(code: kernel::Error) -> Self {
        Self::Native(code)
    }
}

struct Config {
    addr: Option<net::SocketAddr>,
    most: Option<num::NonZeroU32>,
}

fn config(most: u32) -> Config {
    Config {
        addr: Some(net::SocketAddr::from(([127, 0, 0, 1], 1))),
        most: num::NonZeroU32::new(most),
    }
}

impl resource::Remote for Base {
    type Config = Config;
    type Error = Open;
    type Pool = Echo;
    type Link<'d, H, I, T: layer::Client> = Link<'d, H, I, T>;
    const EACH: num::NonZeroU32 = num::NonZeroU32::new(2).expect("two");

    fn most(config: &Config) -> Option<num::NonZeroU32> {
        config.most
    }

    fn open<T: layer::Client>(config: &Config) -> Result<resource::Address<Echo, T>, Open> {
        use dope_dns::Target;
        use dope_manifold::io::layer::peer::Trust;
        let peer = config.addr.as_ref().ok_or(Open::Name)?;
        let to = layer::peer::Peer {
            name: "server",
            trust: Trust::Any,
            identity: None,
            alpn: &[],
            ask: None,
        };
        Ok(resource::Address {
            peer: Target::Peer(peer.into()),
            tls: T::side(&to).map_err(|_refused| Open::Name)?,
            own: (),
        })
    }
}

#[derive(Clone, Copy)]
struct Twin(Base);

impl From<ask::Handle<Echo>> for Twin {
    fn from(handle: ask::Handle<Echo>) -> Self {
        Self(handle.into())
    }
}

impl resource::Remote for Twin {
    type Config = Config;
    type Error = Open;
    type Pool = Echo;
    type Link<'d, H, I, T: layer::Client> = Link<'d, H, I, T>;
    const GROUPS: num::NonZeroU32 = num::NonZeroU32::new(2).expect("two");

    fn most(config: &Config) -> Option<num::NonZeroU32> {
        config.most
    }

    fn open<T: layer::Client>(config: &Config) -> Result<resource::Address<Echo, T>, Open> {
        <Base as resource::Remote>::open(config)
    }
}

struct Byte;

impl ask::Shape<Echo> for Byte {
    type Up = ask::Bare;
    type View<'l> = u8;
    type Owned = u8;
    type Error = Bad;

    fn view(reply: u8, _: &[u8]) -> Result<u8, Bad> {
        Ok(reply)
    }

    fn to_owned(reply: u8) -> Result<u8, Bad> {
        Ok(reply)
    }
}

struct Peer<'a>(&'a play::Net, u32, u32);

impl<'a> Peer<'a> {
    fn new(net: &'a play::Net, count: u32) -> Self {
        Self(net, count, 10_000)
    }
}

impl dope_fiber::Op for Peer<'_> {
    type Output = ();

    fn poll(mut self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        self.2 = self.2.checked_sub(1).expect("a program that goes on");
        for slot in 1..=4 {
            use dope_test::play::What;
            if self.0.at(slot).is_flying(What::Connect) {
                self.0.at(slot).done(What::Connect);
            } else if self.0.at(slot).is_flying(What::Send) {
                let sent = self.0.at(slot).sent(usize::MAX);
                self.1 -= sent.len() as u32;
                let said: Vec<_> = sent.iter().map(|byte| byte + 10 * slot as u8).collect();
                self.0.at(slot).bytes(&said);
            }
        }
        turn.by(turn.now().after(timer::Span::ZERO));
        if self.1 == 0 {
            task::Poll::Ready(())
        } else {
            task::Poll::Pending
        }
    }
}

struct Pair(play::Net);

#[dope_fiber::fiber]
async fn echo(base: Base, query: u8) -> Result<u8, Bad> {
    base.0.ask(query, Byte).into_owned().await
}

impl dope_fiber::Service for Pair {
    type Input = (Base, Base);
    type Output = Result<(), Bad>;

    async fn serve(
        &mut self,
        (primary, replica): (Base, Base),
        fiber: &mut dope_fiber::Frame,
    ) -> Result<(), Bad> {
        use dope_fiber::{Await, several::Join};
        let both = (
            replica.0.ask(1, Byte).into_owned(),
            (primary.0.ask(2, Byte).into_owned(), Peer::new(&self.0, 2)).join(),
        );
        let (second, (first, ())) = both.join().wait(fiber).await;
        assert_eq!((first, second), (Ok(12), Ok(21)));
        for (base, want) in [(primary, 13), (replica, 23)] {
            let both = (echo(base, 3), Peer::new(&self.0, 1)).join();
            assert_eq!(both.wait(fiber).await, (Ok(want), ()));
        }
        Ok(())
    }
}

#[test]
fn pair() {
    let (config, service) = ((&config(1), &config(1)), Pair(play::Net::new()));
    let done = service.run::<play::Engine, (), 1>(config);
    assert_eq!(done.expect("program"), Ok(()));
}

/// a TLS that changes no byte, to see who is given its settings
struct Mark;

impl layer::Client for Mark {
    type Side = u8;
    type Wire<'d, U, P>
        = P
    where
        U: desk::Pool<Fault: From<layer::Fault>>,
        P: desk::Carry<'d, U> + layer::Secure<'d, u8>;

    fn side(_: &layer::peer::Peer<'_>) -> Result<Option<u8>, layer::Refused> {
        Ok(Some(1))
    }
}

struct Sealed(play::Net);

#[dope_fiber::service]
impl Sealed {
    async fn serve(&mut self, secret: resource::Over<Base, Mark>, clear: Base) -> Result<(), Bad> {
        for (base, want) in [(*secret, 13), (clear, 23)] {
            use dope_fiber::several::Join;
            let both = (echo(base, 3), Peer::new(&self.0, 1)).join().await;
            assert_eq!(both, (Ok(want), ()));
        }
        Ok(())
    }
}

/// each pool has its own TLS or none, and who asks does not see it
#[test]
fn over() {
    let (config, service) = ((&config(1), &config(1)), Sealed(play::Net::new()));
    let done = service.run::<play::Engine, (), 1>(config);
    assert_eq!(done.expect("program"), Ok(()));
    assert_eq!(SIDES.take(), [true, false]);
}

#[derive(Clone, Copy)]
struct Total(mutex::Handle<Box<u32>>);

impl resource::Resource for Total {
    type Config<'a> = u32;
    type Error = convert::Infallible;
    type Store = ();
    type Bed<'d> = mem::MaybeUninit<mutex::Port<'d, Box<u32>>>;
    type Part<'d> = &'d mutex::Port<'d, Box<u32>>;
    type Door<'d, I> = ();
    type Asks<'d, I, const J: usize> = keep::Plain<mutex::Place<'d, Box<u32>, I>>;

    fn rows(_: u32, _: num::NonZeroUsize) -> Result<u32, resource::Few> {
        Ok(0)
    }

    fn open<'d, P, I>(
        first: u32,
        site: resource::Site<'_, 'd, P>,
        (): &'d mut (),
        bed: &'d mut Self::Bed<'d>,
    ) -> Result<resource::Opened<'d, Self, I>, convert::Infallible> {
        let port = bed.write(mutex::Port::new(site.gate, Box::new(first)));
        Ok(resource::Opened {
            handle: Self(port.handle(site.at)),
            part: port,
            door: (),
        })
    }

    fn judge<L: log::Log>(first: u32, faults: &mut resource::Faults) {
        if first == 13 {
            faults.add("no count begins at 13");
        }
    }
}

impl<'d, N, H, I> resource::Mount<'d, N, H, I> for Total
where
    N: worker::Nat,
    H: ask::Ports<'d, mutex::Port<'d, Box<u32>>, I> + dope_fiber::Gated<'d>,
{
    type Place = ();
    type Kinds = mutex::Keeper<'d, Box<u32>, H, I>;

    fn mount<K: ring::raw::Kernel>(
        (): (),
        (): &'d mut (),
        _: &mut queue::Ring<'d, K>,
        _: &mut H,
    ) -> Result<Self::Kinds, conn::Miss> {
        Ok(mutex::Keeper::NEW)
    }
}

struct Mixed(play::Net);

#[dope_fiber::fiber]
async fn add(count: Total, base: Base, query: u8) -> Result<u32, Bad> {
    let mut held = count.0.lock().await?;
    **held += u32::from(echo(base, query).await?);
    Ok(**held)
}

impl dope_fiber::Service for Mixed {
    type Input = (Total, (Base, Total));
    type Output = Result<(), Bad>;

    async fn serve(
        &mut self,
        (count, (base, other)): Self::Input,
        fiber: &mut dope_fiber::Frame,
    ) -> Result<(), Bad> {
        use dope_fiber::{Await, several::Join};
        let both = (add(count, base, 1), add(count, base, 2)).join();
        let (sums, ()) = (both, Peer::new(&self.0, 2)).join().wait(fiber).await;
        assert_eq!(sums, (Ok(111), Ok(123)), "one after the other");
        assert_eq!(**other.0.lock().wait(fiber).await?, 7);
        Ok(())
    }
}

#[test]
fn mixed() {
    let (config, service) = ((100, (&config(1), 7)), Mixed(play::Net::new()));
    let done = service.run::<play::Engine, (), 2>(config);
    assert_eq!(done.expect("program"), Ok(()));
}

struct Row;

#[dope_fiber::service]
impl Row {
    async fn serve(&mut self, one: Total, _none: (), two: Total, last: Total) -> Result<u32, Bad> {
        let (one, two) = (one.0.lock().await?, two.0.lock().await?);
        Ok(**one * 100 + **two * 10 + **last.0.lock().await?)
    }
}

/// as many resources as a service names, each with its own configuration
#[test]
fn row() {
    let _net = play::Net::new();
    let sum = Row.run::<play::Engine, (), 1>((1, ((), (2, 3))));
    assert_eq!(sum.expect("program"), Ok(123));
}

#[test]
fn judged() {
    let (config, service) = ((13, (&config(1), 13)), Mixed(play::Net::new()));
    let done = service.run::<play::Engine, (), 2>(config);
    let told = done.err().map(|cause| cause.to_string());
    let both = "no count begins at 13\nno count begins at 13";
    assert_eq!(
        told.as_deref(),
        Some(both),
        "nothing was opened, all is told"
    );
}

struct Aside(play::Net);

impl dope_fiber::Service for Aside {
    type Input = Twin;
    type Output = Result<(), Bad>;

    async fn serve(&mut self, Twin(base): Twin, fiber: &mut dope_fiber::Frame) -> Result<(), Bad> {
        use dope_fiber::{
            Await,
            several::{Join, TryJoin},
        };
        let asks = [1, ASIDE, 2].map(|query| echo(base, query));
        let both = (asks.try_join(), Peer::new(&self.0, 3)).join();
        let (said, ()) = both.wait(fiber).await;
        let said: Vec<_> = said?.collect();
        assert_eq!(said, [11, 24, 12], "one connection for each group");
        let both = (echo(base, 3), Peer::new(&self.0, 1)).join();
        assert_eq!(both.wait(fiber).await, (Ok(13), ()), "the first goes on");
        Ok(())
    }
}

#[test]
fn groups() {
    let service = Aside(play::Net::new());
    let done = service.run::<play::Engine, (), 3>(&config(1));
    assert_eq!(done.expect("program"), Ok(()));
}

struct Wide(play::Net);

impl dope_fiber::Service for Wide {
    type Input = (Base, Base);
    type Output = Result<(), Bad>;

    async fn serve(
        &mut self,
        (one, wide): (Base, Base),
        fiber: &mut dope_fiber::Frame,
    ) -> Result<(), Bad> {
        use dope_fiber::{
            Await,
            several::{Join, TryJoin},
        };
        let asks = [0, 0, 0, 0, 0].map(|query| wide.0.ask(query, Byte).into_owned());
        let (said, ()) = (asks.try_join(), Peer::new(&self.0, 5))
            .join()
            .wait(fiber)
            .await;
        let mut said: Vec<_> = said?.collect();
        said.sort_unstable();
        assert_eq!(said, [20, 20, 30, 30, 40], "two on a lane, three lanes");
        let both = (one.0.ask(0, Byte).into_owned(), Peer::new(&self.0, 1)).join();
        assert_eq!(both.wait(fiber).await, (Ok(10), ()));
        Ok(())
    }
}

#[test]
fn lanes() {
    use dope_fiber::resource::Resource;
    let run = |most| {
        let (config, service) = ((&config(1), &config(most)), Wide(play::Net::new()));
        service.run::<play::Engine, (), 5>(config)
    };
    assert_eq!(run(3).expect("program"), Ok(()));
    let many = "cannot place the connections: a worker holds 4 connections of one kind at most";
    for most in [5, u32::MAX] {
        let run = run(most).map_err(|cause| cause.to_string());
        assert_eq!(run, Err(many.to_owned()));
    }
    let rows = |most, workers| {
        let workers = num::NonZeroUsize::new(workers).expect("workers");
        let rows = Base::rows(&config(most), workers);
        rows.map_err(|few| few.to_string())
    };
    for (most, workers, want) in [(0, 4, 2), (4, 4, 1), (10, 4, 3), (1000, 4, 64)] {
        assert_eq!(rows(most, workers), Ok(want), "the largest share");
    }
    for (most, want) in [(0, 2), (1, 1), (10, 10), (1000, 64)] {
        assert_eq!(rows(most, 1), Ok(want), "as far as a pool holds it");
    }
    let few = "at most 3 connections are too few for 4 workers, each opens one of its own";
    assert_eq!(rows(3, 4), Err(few.to_owned()));
    let one = num::NonZeroUsize::MIN;
    assert_eq!(Twin::rows(&config(1000), one), Ok(64), "with every group");
}
