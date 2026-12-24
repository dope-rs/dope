use dope::{timer, wake};
use dope_manifold::{chore, conn, desk, io, worker};
use dope_sys::socket::addr;
use o3::proof::region;
use std::{convert, fmt, net, ops};

type Names = region::Graft<(), 0>;

pub enum Site {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Trouble {
    Dns(dope_dns::Fault),
    Miss(desk::Miss),
}

impl fmt::Display for Trouble {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Dns(cause) => cause.fmt(f),
            Self::Miss(cause) => cause.fmt(f),
        }
    }
}

impl From<desk::Miss> for Trouble {
    fn from(miss: desk::Miss) -> Self {
        Self::Miss(miss)
    }
}

impl desk::Pool for Site {
    type Query = u8;
    type Reply = u8;
    type Fault = Trouble;
    type Pin = convert::Infallible;
    type Own = ();
    const DEPTH: usize = 1;
    const ENDLESS: bool = false;
    const MOST: u32 = 0;
    const UP: usize = 0;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(100), timer::Span::ms(30_000));
    const WARM: bool = false;
}

pub struct App<'d> {
    pub(super) names: desk::Desk<'d, dope_dns::Lookup<Names>>,
    pub(super) site: desk::Desk<'d, Site>,
    pub log: Vec<String>,
    pub took: u64,
    pub(super) asks: u32,
    pub(super) wake: Option<wake::Wake<'d>>,
}

impl worker::Host for App<'_> {
    type Log = dope_test::Told;
}

impl<'d> desk::Lend<'d, dope_dns::Lookup<Names>> for App<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, dope_dns::Lookup<Names>> {
        &mut self.names
    }
}

impl<'d> desk::Lend<'d, Site> for App<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Site> {
        &mut self.site
    }
}

fn list(peers: &[addr::Internet]) -> Vec<net::SocketAddr> {
    peers.iter().map(|peer| peer.into_std()).collect()
}

impl<'d> dope_dns::Hear<'d> for App<'d> {
    type Path = Names;
    type Key = usize;

    fn hear(&mut self, key: usize, news: dope_dns::News<'_, 'd>) {
        let group = self.site.group(key).expect("group");
        let (text, change) = match news {
            dope_dns::News::Found {
                peers,
                hint,
                over,
                ttl,
                took,
            } => {
                self.took = took.as_millis() as u64;
                let text = format!("{:?}+{over} {ttl:?}", list(peers));
                (text, Some(group.aim(&mut self.site, peers, hint)))
            }
            dope_dns::News::Stale(fault) => (format!("Stale({fault:?})"), None),
            dope_dns::News::Gone(fault) => {
                let change = group.void(&mut self.site, Trouble::Dns(fault));
                (format!("Gone({fault:?})"), Some(change))
            }
        };
        let change = change.map(|change| [change.added, change.kept, change.retired]);
        self.log.push(format!("{text} {change:?}"));
    }
}

pub struct Asker;

impl<'d> chore::Chore<'d> for Asker {
    type Host = App<'d>;
    type Work = desk::Wait<'d, Site>;
    type Out = convert::Infallible;

    fn turn(
        &mut self,
        work: &mut Self::Work,
        host: &mut App<'d>,
        _: timer::Tick,
        wake: wake::Wake<'d>,
    ) -> ops::ControlFlow<convert::Infallible, timer::Due> {
        host.wake = Some(wake);
        loop {
            use dope_manifold::desk::Look;
            match work.look(&host.site) {
                Look::Idle(idle) if host.asks > 0 => {
                    host.asks -= 1;
                    idle.ask(&mut host.site, wake, 7);
                }
                Look::Done(answer, busy) => {
                    host.log.push(format!("asked {:?}", answer));
                    busy.end();
                    continue;
                }
                _ => {}
            }
            return ops::ControlFlow::Continue(timer::Due::NONE);
        }
    }
}

pub struct Echo<'d>(Option<desk::Tag<'d, Site>>);

impl<'d> io::Protocol<'d> for Echo<'d> {
    type Host = App<'d>;
    type Hold = desk::Lane<'d, Site>;
    type Work = ();
    type Load = &'d [u8];
    type Error = ();
    const RX: usize = 8;
    const TX: usize = 8;
    const DUPLEX: bool = false;
    const FIRST: bool = true;

    fn open(_: &mut App<'d>, _: &mut Self::Hold, _: io::Origin) -> Self {
        Self(None)
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn {
            hold, host, mut io, ..
        }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, ()> {
        use dope_manifold::desk::Next;
        if let Some(&mut [byte]) = io.input().take(1)
            && let Some(tag) = self.0.take()
        {
            tag.done(&mut host.site, byte);
        }
        let wake = io.wake();
        let Some(Next::Query(pull)) = hold.pull(&mut host.site, wake) else {
            return Ok(io.rest());
        };
        let (tag, query) = pull.mark(usize::MAX);
        self.0 = Some(tag);
        io.space().put(&[query]).map_err(|_| ())?;
        Ok(io.read())
    }
}

impl<'d> desk::Carry<'d, Site> for Echo<'d> {
    fn blame(cause: io::Cause<&()>) -> Trouble {
        Trouble::Miss(match cause {
            io::Cause::Native(code) => desk::Miss::Refused(code),
            _ => desk::Miss::Lost,
        })
    }
}

impl io::Pace for Echo<'_> {
    const READ: timer::Span = timer::Span::NEVER;
    const WAIT: timer::Span = timer::Span::NEVER;
    const SEND: timer::Span = timer::Span::NEVER;
    const SHUT: Option<timer::Span> = None;
    const UNITS: u32 = 1;
}

impl<'d> conn::Kind<'d> for Echo<'d> {
    type Protocol = Self;
    type Intake = conn::Own<2>;
    type Pace = Self;
    type Door = desk::Dial<'d, Site>;
    const BESIDE: bool = true;
}

impl App<'_> {
    pub fn want(&mut self) {
        self.asks += 1;
        self.wake.expect("wake").wake();
    }
}
