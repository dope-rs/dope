use dope::timer;
use dope_dns::wire;
use dope_fiber::{
    Service as _, ask,
    resource::{self, names},
    time,
};
use dope_manifold::{conn, desk, io::layer};
use dope_test::play;
use std::{marker, net, num, pin, task};

fn server(last: u8) -> net::SocketAddr {
    net::SocketAddr::from(([127, 0, 0, last], 53))
}

fn servers() -> dope_dns::Servers {
    dope_dns::Servers::new([server(1)]).expect("server")
}

fn target(text: &str) -> dope_dns::Target {
    dope_dns::Target::parse(text, None).expect("target")
}

fn address(last: u8) -> net::SocketAddr {
    net::SocketAddr::from(([10, 0, 0, last], 53))
}

struct Zone {
    last: u8,
    code: u8,
    six: bool,
}

struct Answer<'a> {
    net: &'a play::Net,
    slot: u32,
    peer: net::SocketAddr,
    since: Option<timer::Tick>,
    fresh: bool,
    zone: Zone,
    count: u8,
}

impl<'a> Answer<'a> {
    fn dns(net: &'a play::Net, slot: u32, last: u8) -> Self {
        Self {
            net,
            slot,
            peer: server(1),
            since: None,
            fresh: false,
            zone: Zone {
                last,
                code: 0,
                six: false,
            },
            count: 2,
        }
    }

    fn reply(&mut self, bytes: &[u8]) -> Vec<u8> {
        let mut frames = Vec::new();
        let mut rest = bytes;
        while let [high, low, tail @ ..] = rest {
            let (question, next) = tail.split_at(u16::from_be_bytes([*high, *low]).into());
            rest = next;
            let kind = question[question.len() - 3];
            let last = if question[13..].starts_with(b"two") {
                2
            } else {
                self.zone.last
            };
            let mut body = question.to_vec();
            body[2..4].copy_from_slice(&[0x81, 0x80 | self.zone.code]);
            if self.zone.code == 0 && (kind == 1 || self.zone.six) {
                body[7] = 1;
                body.extend([0xc0, 12, 0, kind, 0, 1, 0, 0, 0, 1, 0]);
                match kind {
                    1 => body.extend([4, 10, 0, 0, last]),
                    28 => body.extend([16, 32, 1, 13, 184, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, last]),
                    _ => panic!("unexpected question {kind}"),
                }
            }
            frames.extend((body.len() as u16).to_be_bytes());
            frames.extend(body);
            self.count -= 1;
        }
        frames
    }
}

impl dope_fiber::Op for Answer<'_> {
    type Output = ();

    fn poll(mut self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        let (net, slot) = (self.net, self.slot);
        if self.count == 0 {
            return task::Poll::Ready(());
        }
        if let Some(dial) = net.at(slot).peek(play::What::Connect) {
            assert_eq!(dial.peer, Some(self.peer));
            self.fresh = false;
            net.at(slot).done(play::What::Connect);
        } else if net.at(slot).is_flying(play::What::Send) {
            assert!(!self.fresh, "expected a connection to {}", self.peer);
            let reply = self.reply(&net.at(slot).sent(usize::MAX));
            net.at(slot).bytes(&reply);
        }
        let now = turn.now();
        let since = *self.since.get_or_insert(now);
        assert!(now.since(since).get() < 100_000, "silent slot {slot}");
        turn.by(turn.now().after(timer::Span::ZERO));
        task::Poll::Pending
    }
}

struct Handler(play::Net);

impl dope_fiber::Service for Handler {
    type Input = names::Names;
    type Output = ();

    async fn serve(&mut self, names: Self::Input, fiber: &mut dope_fiber::Frame) {
        use dope_fiber::{Await, several::Join};
        let ip = names.lookup("127.0.0.1", 53).wait(fiber).await;
        assert_eq!(ip.expect("literal"), [server(1)]);
        assert!(self.0.log().is_empty());
        let mut answer = Answer::dns(&self.0, 1, 7);
        answer.zone.six = true;
        let both = (names.lookup("api.example", 80), answer).join();
        let (peers, ()) = both.wait(fiber).await;
        let want = ["10.0.0.7:80", "[2001:db8::7]:80"];
        assert_eq!(
            peers.expect("both families"),
            want.map(|s| s.parse::<net::SocketAddr>().expect("address"))
        );
    }
}

#[test]
fn lookup() {
    let service = Handler(play::Net::new());
    service
        .run::<play::Engine, (), 2>(&servers())
        .expect("at once");
    let service = Handler(play::Net::new());
    service
        .run::<play::Engine, (), 1>(&servers())
        .expect("in turn");
}

struct Second(play::Net);

impl dope_fiber::Service for Second {
    type Input = names::Names;
    type Output = ();

    async fn serve(&mut self, names: Self::Input, fiber: &mut dope_fiber::Frame) {
        use dope::Away;
        use dope_fiber::{Await, Op, resource::names::Error, several::Join};
        use std::error::Error as _;
        let net = &self.0;
        let mut broken = Answer::dns(net, 1, 1);
        broken.zone.code = 2;
        let mut other = Answer::dns(net, 2, 7);
        other.peer = server(2);
        let all = (names.lookup("api.example", 53), broken, other).join();
        let (peers, (), ()) = all.wait(fiber).await;
        assert_eq!(peers.expect("the second server"), [address(7)]);
        let mut gone = Answer::dns(net, 1, 1);
        gone.zone.code = 3;
        let both = (names.lookup("no.example", 53), gone).join();
        let (peers, ()) = both.wait(fiber).await;
        assert_eq!(peers, Err(Error::Lookup(dope_dns::Fault::Absent)));
        let wrong = names.lookup("no-.example", 53).wait(fiber).await;
        assert!(matches!(wrong, Err(Error::Invalid(_))));
        let late = names.lookup("late.example", 53).timeout(timer::Span::ms(5));
        let Err(late) = late.wait(fiber).await else {
            panic!("in time")
        };
        assert_eq!(late, Error::Late(time::Elapsed { sent: false }));
        assert!(late.source().is_some_and(|cause| cause.is::<Away>()));
    }
}

#[test]
fn second() {
    let servers = dope_dns::Servers::new([server(1), server(2)]).expect("servers");
    let service = Second(play::Net::new());
    service
        .run::<play::Engine, (), 2>(&servers)
        .expect("second");
}

#[derive(Debug)]
enum Bad {
    Name,
    Dns(dope_dns::Fault),
    Full,
    Late,
}

impl From<dope::Parse> for Bad {
    fn from(_: dope::Parse) -> Self {
        Self::Name
    }
}

impl From<dope_dns::Fault> for Bad {
    fn from(cause: dope_dns::Fault) -> Self {
        Self::Dns(cause)
    }
}

impl From<ask::Full> for Bad {
    fn from(_: ask::Full) -> Self {
        Self::Full
    }
}

impl From<time::Elapsed> for Bad {
    fn from(_: time::Elapsed) -> Self {
        Self::Late
    }
}

/// with `E` connections
#[derive(Clone, Copy)]
struct Client<const E: u32 = 1>(ask::Handle<dope_dns::Lookup<names::Path>>);

impl<const E: u32> From<ask::Handle<dope_dns::Lookup<names::Path>>> for Client<E> {
    fn from(handle: ask::Handle<dope_dns::Lookup<names::Path>>) -> Self {
        Self(handle)
    }
}

struct Link<H, I>(marker::PhantomData<fn(&mut H, I)>);

impl<'d, H: dope_dns::Hear<'d, I>, I> conn::Kind<'d> for Link<H, I> {
    type Protocol = dope_dns::Lane<'d, H, I>;
    type Intake = conn::Own<{ dope_dns::LANES }>;
    type Pace = Self::Protocol;
    type Door = desk::Dial<'d, dope_dns::Lookup<H::Path>, I>;
    const BESIDE: bool = true;
}

impl<const E: u32> resource::Remote for Client<E> {
    type Config = dope_dns::Target;
    type Error = Bad;
    type Pool = dope_dns::Lookup<names::Path>;
    type Link<'d, H, I, T: layer::Client> = Link<H, I>;
    const EACH: num::NonZeroU32 = num::NonZeroU32::new(E).expect("a connection");

    fn most(_: &dope_dns::Target) -> Option<num::NonZeroU32> {
        None
    }

    fn open<T: layer::Client>(
        peer: &dope_dns::Target,
    ) -> Result<resource::Address<Self::Pool, T>, Bad> {
        Ok(resource::Address {
            peer: peer.clone(),
            tls: None,
            own: (),
        })
    }
}

struct Reply;

impl ask::Shape<dope_dns::Lookup<names::Path>> for Reply {
    type Up = ask::Bare;
    type View<'l> = net::IpAddr;
    type Owned = net::IpAddr;
    type Error = Bad;

    fn view(half: wire::Half, _: &[u8]) -> Result<net::IpAddr, Bad> {
        Ok(half.ips.as_ref()[0])
    }

    fn to_owned(ip: net::IpAddr) -> Result<net::IpAddr, Bad> {
        Ok(ip)
    }
}

impl<const E: u32> Client<E> {
    fn ask(self) -> impl dope_fiber::Op<Output = Result<net::IpAddr, Bad>> {
        use dope_dns::{
            Name,
            wire::{Kind, Question},
        };
        let question = Question {
            name: Name::parse("host.example").expect("name"),
            kind: Kind::Four,
        };
        self.0.ask(question, Reply).into_owned()
    }

    async fn check(
        self,
        net: &play::Net,
        slot: u32,
        peer: net::SocketAddr,
        fresh: bool,
        fiber: &mut dope_fiber::Frame,
    ) {
        use dope_fiber::{Await, several::Join};
        let answer = Answer {
            peer,
            fresh,
            count: 1,
            ..Answer::dns(net, slot, 42)
        };
        let (result, ()) = (self.ask(), answer).join().wait(fiber).await;
        assert_eq!(result.expect("reply"), address(42).ip());
    }
}

struct Pair(play::Net);

impl Pair {
    async fn follow(
        &self,
        one: Client,
        other: Client,
        [left, right, dns]: [u32; 3],
        fiber: &mut dope_fiber::Frame,
    ) {
        use dope_fiber::Await;
        let net = &self.0;
        Answer::dns(net, dns, 1).wait(fiber).await;
        one.check(net, left, address(1), true, fiber).await;
        other.check(net, right, address(9), true, fiber).await;
        Answer::dns(net, dns, 3).wait(fiber).await;
        one.check(net, left, address(3), true, fiber).await;
        other.check(net, right, address(9), false, fiber).await;
    }
}

impl dope_fiber::Service for Pair {
    type Input = (Client, (Client, names::Names));
    type Output = ();

    async fn serve(&mut self, (one, (two, _)): Self::Input, fiber: &mut dope_fiber::Frame) {
        self.follow(one, two, [1, 2, 3], fiber).await;
    }
}

#[test]
fn follows() {
    let inputs = (
        &target("one.example:53"),
        (&target("10.0.0.9:53"), &servers()),
    );
    Pair(play::Net::new())
        .run::<play::Engine, (), 1>(inputs)
        .expect("last");
}

struct First(Pair);
struct Middle(Pair);

impl dope_fiber::Service for First {
    type Input = (names::Names, (Client, Client));
    type Output = ();

    async fn serve(&mut self, (_, (one, two)): Self::Input, fiber: &mut dope_fiber::Frame) {
        let rows = dope_dns::LANES;
        self.0
            .follow(one, two, [rows + 1, rows + 2, 1], fiber)
            .await;
    }
}

impl dope_fiber::Service for Middle {
    type Input = (Client, (names::Names, Client));
    type Output = ();

    async fn serve(&mut self, (one, (_, two)): Self::Input, fiber: &mut dope_fiber::Frame) {
        let rows = dope_dns::LANES;
        self.0.follow(one, two, [1, rows + 2, 2], fiber).await;
    }
}

#[test]
fn order() {
    let (one, two, dns) = (target("one.example:53"), target("10.0.0.9:53"), servers());
    let first = First(Pair(play::Net::new()));
    first
        .run::<play::Engine, (), 1>((&dns, (&one, &two)))
        .expect("first");
    let middle = Middle(Pair(play::Net::new()));
    middle
        .run::<play::Engine, (), 1>((&one, (&dns, &two)))
        .expect("middle");
}

struct Gone(play::Net);

impl dope_fiber::Service for Gone {
    type Input = (Client, names::Names);
    type Output = ();

    async fn serve(&mut self, (one, _): Self::Input, fiber: &mut dope_fiber::Frame) {
        use dope_fiber::{Await, several::Join};
        let mut gone = Answer::dns(&self.0, 2, 4);
        gone.zone.code = 3;
        let (reply, ()) = (one.ask(), gone).join().wait(fiber).await;
        assert!(matches!(reply, Err(Bad::Dns(dope_dns::Fault::Absent))));
        Answer::dns(&self.0, 2, 4).wait(fiber).await;
        one.check(&self.0, 1, address(4), true, fiber).await;
    }
}

#[test]
fn gone() {
    let inputs = (&target("one.example:53"), &servers());
    Gone(play::Net::new())
        .run::<play::Engine, (), 1>(inputs)
        .expect("gone");
}

struct Both(play::Net);

impl dope_fiber::Service for Both {
    type Input = (Client, (Client, names::Names));
    type Output = ();

    async fn serve(&mut self, (one, (two, _)): Self::Input, fiber: &mut dope_fiber::Frame) {
        use dope_fiber::Await;
        let mut answer = Answer::dns(&self.0, 3, 1);
        answer.count = 4;
        answer.wait(fiber).await;
        one.check(&self.0, 1, address(1), true, fiber).await;
        two.check(&self.0, 2, address(2), true, fiber).await;
    }
}

#[test]
fn twice() {
    let inputs = (
        &target("one.example:53"),
        (&target("two.example:53"), &servers()),
    );
    Both(play::Net::new())
        .run::<play::Engine, (), 1>(inputs)
        .expect("both");
}

const TWINS: usize = 70;

/// two servers behind one name: the first says 42, if it is there, and the second 43
struct Twins<'a> {
    net: &'a play::Net,
    is_gone: bool,
    says: [u8; 2],
    left: u8,
}

impl dope_fiber::Op for Twins<'_> {
    type Output = ();

    fn poll(mut self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        let Self {
            net,
            is_gone,
            says,
            left,
        } = &mut *self;
        for (slot, says) in (1..).zip(says) {
            let far = net.at(slot);
            if let Some(dial) = far.peek(play::What::Connect) {
                let is_first = dial.peer == Some(address(1));
                if is_first && *is_gone {
                    far.fail(play::What::Connect, libc::ECONNREFUSED);
                } else {
                    *says = if is_first { 42 } else { 43 };
                    far.done(play::What::Connect);
                }
            } else if far.is_flying(play::What::Send) {
                let mut answer = Answer::dns(net, slot, *says);
                answer.count = *left;
                far.bytes(&answer.reply(&far.sent(usize::MAX)));
                *left = answer.count;
            }
        }
        if *left == 0 {
            return task::Poll::Ready(());
        }
        turn.by(turn.now().after(timer::Span::ZERO));
        task::Poll::Pending
    }
}

/// asks more than one connection takes, at once: who answers
struct Whose(play::Net, bool);

impl dope_fiber::Service for Whose {
    type Input = (Client<2>, names::Names);
    type Output = Vec<net::IpAddr>;

    async fn serve(
        &mut self,
        (one, _): Self::Input,
        fiber: &mut dope_fiber::Frame,
    ) -> Self::Output {
        use dope_fiber::{Await, several::Join};
        use std::array::from_fn;
        let Self(net, is_gone) = &*self;
        let mut both = Answer::dns(net, 3, 1);
        both.zone.six = true;
        both.wait(fiber).await;
        let twins = Twins {
            net,
            is_gone: *is_gone,
            says: [0; 2],
            left: TWINS as u8,
        };
        let all = from_fn::<_, TWINS, _>(|_at| one.ask()).join();
        let (replies, ()) = (all, twins).join().wait(fiber).await;
        let replies = replies.map(|reply| reply.expect("a reply"));
        replies.collect()
    }
}

/// a pool speaks to one server, however many its name has
#[test]
fn whose() {
    for (is_gone, says) in [(false, 42), (true, 43)] {
        const HANDS: usize = TWINS + 1;
        let inputs = (&target("one.example:53"), &servers());
        let replies = Whose(play::Net::new(), is_gone)
            .run::<play::Engine, (), HANDS>(inputs)
            .expect("both");
        assert_eq!(replies, [address(says).ip(); TWINS]);
    }
}

/// waits until somebody dials: where he stands, and whom he dials
struct Dialled<'a>(&'a play::Net, u32);

impl dope_fiber::Op for Dialled<'_> {
    type Output = (u32, net::SocketAddr);

    fn poll(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        for slot in 1..=4 {
            if let Some(dial) = self.0.at(slot).peek(play::What::Connect) {
                return task::Poll::Ready((slot, dial.peer.expect("an address")));
            }
        }
        self.1 = self.1.checked_sub(1).expect("somebody dials");
        turn.by(turn.now().after(timer::Span::ZERO));
        task::Poll::Pending
    }
}

/// a name whose addresses refuse, all but the last
struct Local(play::Net, Vec<net::SocketAddr>);

#[dope_fiber::fiber]
async fn refuse(net: &play::Net, all: &[net::SocketAddr]) {
    for (at, want) in all.iter().enumerate() {
        // a few passes, far less than a pause: the next is dialled at once
        let (slot, peer) = Dialled(net, 10).await;
        assert_eq!(peer, *want, "{all:?}");
        if at + 1 == all.len() {
            let answer = Answer {
                peer,
                count: 1,
                ..Answer::dns(net, slot, 42)
            };
            answer.await;
        } else {
            net.at(slot).fail(play::What::Connect, libc::ECONNREFUSED);
        }
    }
}

impl dope_fiber::Service for Local {
    type Input = Client;
    type Output = ();

    async fn serve(&mut self, one: Client, fiber: &mut dope_fiber::Frame) {
        use dope_fiber::{Await, several::Join};
        let both = (one.ask(), refuse(&self.0, &self.1)).join();
        let (reply, ()) = both.wait(fiber).await;
        assert_eq!(reply.expect("the last answers"), address(42).ip());
    }
}

/// without a resolver of ours: as many addresses as the system has for the name
#[test]
fn local() {
    use std::net::ToSocketAddrs as _;
    let all = ("localhost", 53).to_socket_addrs().expect("localhost");
    let service = Local(play::Net::new(), all.collect());
    service
        .run::<play::Engine, (), 2>(&target("localhost:53"))
        .expect("local");
}

struct Alone(play::Net);

impl dope_fiber::Service for Alone {
    type Input = Client;
    type Output = ();

    async fn serve(&mut self, one: Client, fiber: &mut dope_fiber::Frame) {
        one.check(&self.0, 1, address(9), true, fiber).await;
        let dials = self
            .0
            .log()
            .into_iter()
            .filter(|op| *op == play::What::Connect);
        assert_eq!(dials.count(), 1);
    }
}

#[test]
fn without() {
    let service = Alone(play::Net::new());
    service
        .run::<play::Engine, (), 1>(&target("10.0.0.9:53"))
        .expect("alone");
}
