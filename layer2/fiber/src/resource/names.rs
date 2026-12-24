use crate::{ask, resource, time};
use dope::queue;
use dope_dns::{invalid, wire};
use dope_manifold::{chore, conn, worker};
use dope_sys::{kernel, ring};
use std::{cell, error, fmt, mem, net, num, rc};

pub(super) const MOST: usize = 64;
const LANES: num::NonZeroU32 = {
    use o3::proof::width::Given;
    <num::NonZeroU32 as Given<{ dope_dns::LANES as u64 }>>::GIVEN
};

pub enum Path {}

type Lookup = dope_dns::Lookup<Path>;

/// the names that other resources follow
#[derive(Clone, Default)]
pub struct List(rc::Rc<cell::RefCell<Vec<(u32, dope_dns::Target)>>>);

impl List {
    pub(crate) fn follow(&self, at: u32, target: dope_dns::Target) {
        self.0.borrow_mut().push((at, target));
    }
}

/// the DNS resolver of a worker
#[derive(Clone, Copy)]
pub struct Names {
    to: ask::Handle<Lookup>,
    servers: usize,
}

impl resource::Resource for Names {
    const NAMES: bool = true;
    type Config<'a> = &'a dope_dns::Servers;
    type Error = kernel::Error;
    type Store = Option<conn::Rooms>;
    type Bed<'d> = mem::MaybeUninit<ask::Port<'d, Lookup>>;
    type Part<'d> = &'d ask::Port<'d, Lookup>;
    type Door<'d, I> = (resource::Lanes<'d, Lookup, I>, List);
    type Asks<'d, I, const J: usize> = [ask::Place<'d, Lookup, I>; J];

    fn rows(_: &dope_dns::Servers, _: num::NonZeroUsize) -> Result<u32, resource::Few> {
        Ok(LANES.get())
    }

    fn open<'d, P, I>(
        servers: &dope_dns::Servers,
        site: resource::Site<'_, 'd, P>,
        rooms: &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) -> Result<resource::Opened<'d, Self, I>, kernel::Error> {
        let salt = site.salt();
        let (desk, dial) = Lookup::desk(site.region, servers, salt);
        let port = &*bed.write(ask::Port::new(site.gate, desk));
        let handle = Self {
            to: port.handle(site.at),
            servers: servers.as_ref().len(),
        };
        let lanes = resource::Lanes {
            dial: dial.at(),
            count: LANES,
            rooms,
        };
        Ok(resource::Opened {
            handle,
            part: port,
            door: (lanes, site.names.unwrap_or_default()),
        })
    }
}

impl<'d, N, H, I> resource::Mount<'d, N, H, I> for Names
where
    N: worker::Nat + 'd,
    H: dope_dns::Hear<'d, I, Key = u32, Path = Path>,
{
    type Place = conn::Bed<'d, dope_dns::Lane<'d, H, I>, N>;
    type Kinds = (
        conn::Conns<'d, dope_dns::Lane<'d, H, I>, N>,
        chore::Team<'d, dope_dns::Seek<'d, H, I>, MOST>,
    );

    fn mount<K: ring::raw::Kernel>(
        (lanes, List(names)): Self::Door<'d, I>,
        place: &'d mut Self::Place,
        ring: &mut queue::Ring<'d, K>,
        host: &mut H,
    ) -> Result<Self::Kinds, conn::Miss> {
        let rows = lanes.mount(place, ring, host)?;
        let names = names.take().into_iter();
        let seeks = names.map(|(at, target)| dope_dns::Seek::new(target, at));
        Ok((rows, chore::Team::new(seeks, host)))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Invalid(invalid::Name),
    Lookup(dope_dns::Fault),
    Full(ask::Full),
    Late(time::Elapsed),
}

impl From<dope_dns::Fault> for Error {
    fn from(cause: dope_dns::Fault) -> Self {
        Self::Lookup(cause)
    }
}

impl From<ask::Full> for Error {
    fn from(cause: ask::Full) -> Self {
        Self::Full(cause)
    }
}

impl From<time::Elapsed> for Error {
    fn from(cause: time::Elapsed) -> Self {
        Self::Late(cause)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(cause) => cause.fmt(f),
            Self::Lookup(cause) => cause.fmt(f),
            Self::Full(cause) => cause.fmt(f),
            Self::Late(cause) => cause.fmt(f),
        }
    }
}

impl error::Error for Error {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Invalid(cause) => cause.source(),
            Self::Lookup(cause) => cause.source(),
            Self::Full(cause) => cause.source(),
            Self::Late(cause) => cause.source(),
        }
    }
}

struct Half;

impl ask::Shape<Lookup> for Half {
    type Up = ask::Bare;
    type View<'l> = wire::Half;
    type Owned = wire::Half;
    type Error = Error;

    fn view(half: wire::Half, _: &[u8]) -> Result<wire::Half, Error> {
        Ok(half)
    }

    fn to_owned(half: wire::Half) -> Result<wire::Half, Error> {
        Ok(half)
    }

    fn is_kept(&self) -> bool {
        false
    }
}

impl Names {
    /// the addresses of a host, IPv4 and IPv6
    ///
    /// ```
    /// use dope_fiber::resource::names::{Error, Names};
    ///
    /// #[dope_fiber::fiber]
    /// async fn count(names: Names) -> Result<usize, Error> {
    ///     Ok(names.lookup("example.com", 443).await?.len())
    /// }
    /// ```
    pub fn lookup(
        self,
        host: &str,
        port: u16,
    ) -> impl crate::Op<Output = Result<Vec<net::SocketAddr>, Error>> + use<> {
        let (ip, name) = (host.parse(), dope_dns::Name::parse(host));
        use crate::ask::part::Safe;
        Safe(crate::Fiber::new(async move |fiber| {
            use crate::{Await, several::Join};
            if let Ok(ip) = ip {
                return Ok(vec![net::SocketAddr::new(ip, port)]);
            }
            let name = name.map_err(Error::Invalid)?;
            let four = self.half(name, wire::Kind::Four);
            let six = self.half(name, wire::Kind::Six);
            let (four, mut six) = (four, six).join().wait(fiber).await;
            if let Err(Error::Full(_)) = six {
                let again = self.half(name, wire::Kind::Six);
                six = again.wait(fiber).await;
            }
            let halves = match (four, six) {
                (Err(Error::Lookup(four)), Err(Error::Lookup(six))) => {
                    let fault = if four.is_final() { six } else { four };
                    return Err(Error::Lookup(fault));
                }
                (Ok(four), Ok(six)) => [Some(four), Some(six)],
                (Ok(half), Err(Error::Lookup(_))) | (Err(Error::Lookup(_)), Ok(half)) => {
                    [Some(half), None]
                }
                (Err(error), _) | (_, Err(error)) => return Err(error),
            };
            let ips = halves.iter().flatten().flat_map(|half| half.ips.as_ref());
            Ok(ips.map(|&ip| net::SocketAddr::new(ip, port)).collect())
        }))
    }

    fn half(
        self,
        name: dope_dns::Name,
        kind: wire::Kind,
    ) -> impl crate::Op<Output = Result<wire::Half, Error>> {
        crate::Fiber::new(async move |fiber| {
            use dope_dns::wire::Question;
            let question = Question { name, kind };
            let mut server = 0;
            loop {
                use crate::{
                    Await,
                    ask::At,
                    ask::{Ask, Asked},
                };
                let ask = Ask::new(self.to, question, Half, At(server));
                let half = Asked::from(ask).wait(fiber).await;
                server += 1;
                match half {
                    Err(Error::Lookup(fault)) if !fault.is_final() && server < self.servers => {}
                    half => return half,
                }
            }
        })
    }
}
