use crate::fiber::{self, door};
use dope::queue;
use dope_fiber::resource;
use dope_manifold::{conn, post, worker};
use dope_sys::ring;
use std::{marker, net, num, rc};

/// a UDP socket of `ROWS` connections with `S` streams each: `I` says what guests may do, `O` whom we dial
///
/// ```
/// use dope_fiber::file::pipe::Pipe;
/// use dope_quic::{app::Limits, fiber::{Socket, Terms}};
///
/// struct Guest;
///
/// impl Terms for Guest {
///     const LIMITS: Limits = Limits {
///         streams: [1, 0],
///         data: [65536; 2],
///         datagram: 0,
///         idle: dope::timer::Span::ms(30_000),
///     };
/// }
///
/// struct Echo;
///
/// #[dope_fiber::service]
/// impl Echo {
///     async fn serve(&mut self, quic: Socket<Guest, (), 1, 64>) {
///         loop {
///             let guest = quic.accept().await;
///             while let Ok(Pipe { mut come, mut out }) = guest.accept().await {
///                 while let Ok(Some(bytes)) = come.read().await {
///                     let _ = out.send(bytes).await;
///                 }
///                 let _ = out.finish();
///             }
///         }
///     }
/// }
/// ```
pub struct Socket<I, O, const S: usize, const ROWS: u32> {
    pub(super) board: rc::Rc<fiber::board::Board>,
    pub(super) terms: marker::PhantomData<(I, O)>,
}

impl<I, O, const S: usize, const ROWS: u32> Clone for Socket<I, O, S, ROWS> {
    fn clone(&self) -> Self {
        Self {
            board: self.board.clone(),
            terms: marker::PhantomData,
        }
    }
}

impl<I, O, const S: usize, const ROWS: u32> Socket<I, O, S, ROWS> {
    /// pages for datagrams that go out
    const PAGES: u32 = 512;
    const SENDS: num::NonZeroU8 = num::NonZeroU8::MIN.saturating_add(63);

    pub fn local(&self) -> net::SocketAddr {
        self.board.local
    }

    /// the next guest whose handshake is done
    #[dope_fiber::fiber]
    pub async fn accept(&self) -> fiber::Conn {
        loop {
            let next = self.board.come.guests.borrow_mut().pop_front();
            if let Some(conn) = next {
                return conn;
            }
            self.board.come.door.notified().await;
        }
    }

    /// one attempt; how often and when is the caller's
    pub fn dial(&self, to: &fiber::Target) -> fiber::Dial {
        fiber::Dial::new(self.board.clone(), to.clone())
    }

    /// what comes to the socket and is not QUIC (RFC 9443, 3): its first byte is below 0x40
    #[dope_fiber::fiber]
    pub async fn recv(&self) -> (net::SocketAddr, Vec<u8>) {
        loop {
            if let Some(packet) = self.board.come.others.next() {
                return packet;
            }
            self.board.come.news.notified().await;
        }
    }

    /// a packet beside QUIC, now or never
    pub fn send(&self, to: net::SocketAddr, bytes: Vec<u8>) -> Result<(), queue::Full> {
        self.board.go.put((to, bytes))?;
        self.board.bell.wake();
        Ok(())
    }

    /// another road to a peer, for as long as it is held
    pub fn detour(&self, peer: net::SocketAddr) -> fiber::Detour {
        fiber::Detour::new(self.board.clone(), peer)
    }
}

impl<I: fiber::Terms, O: fiber::Terms, const S: usize, const ROWS: u32> resource::Resource
    for Socket<I, O, S, ROWS>
{
    type Config<'a> = &'a fiber::Config;
    type Error = fiber::Error;
    type Store = Option<post::Rooms<{ door::LANDS }>>;
    type Bed<'d> = ();
    type Part<'d> = ();
    type Door<'d, X> = fiber::Door<'d, I, O, S, ROWS>;
    type Asks<'d, X, const J: usize> = ();

    fn rows(_: &fiber::Config, _: num::NonZeroUsize) -> Result<u32, resource::Few> {
        Ok(1)
    }

    fn open<'d, P, X>(
        config: &fiber::Config,
        site: resource::Site<'_, 'd, P>,
        rooms: &'d mut Self::Store,
        (): &'d mut (),
    ) -> Result<resource::Opened<'d, Self, X>, fiber::Error> {
        use crate::{
            endpoint::{Plan, Worker},
            fiber::mux::Point,
        };
        use dope::{datagram::Quic, random::Domain};
        use std::num::NonZeroU16;
        let quic = Quic {
            count: NonZeroU16::MIN,
            ahead: 0,
        };
        let (mut files, local) = quic.bind(config.bind).map_err(fiber::Error::Bind)?;
        let serve = config.serve.clone().map(|fiber::Serve { tls, secret }| {
            use crate::endpoint::{self, Reset};
            let reset = Reset::new(&secret, "dope").map_err(fiber::Error::Secret)?;
            let tls = tls.into();
            Ok(endpoint::Serve { tls, reset })
        });
        let point = Point::new(Plan {
            seed: site.seed.derive(Domain::new(*b"a socket", site.at.into())),
            worker: Worker::ONE,
            serve: serve.transpose()?,
            dial: None,
            // its rows and their windows are the bound of what it holds
            purse: None,
        })
        .map_err(fiber::Error::Start)?;
        let board = rc::Rc::new(fiber::board::Board::new(local));
        Ok(resource::Opened {
            handle: Self {
                board: board.clone(),
                terms: marker::PhantomData,
            },
            part: (),
            door: fiber::Door {
                point,
                file: files.remove(0),
                board,
                rooms,
            },
        })
    }
}

impl<'d, N, H, X, I, O, const S: usize, const ROWS: u32> resource::Mount<'d, N, H, X>
    for Socket<I, O, S, ROWS>
where
    N: worker::Nat + 'd,
    H: worker::Host,
    I: fiber::Terms,
    O: fiber::Terms,
{
    type Place = post::Bed<'d, N>;
    type Kinds = fiber::Keeper<'d, I, O, N, H, S, ROWS>;

    fn mount<K: ring::raw::Kernel>(
        fiber::Door {
            point,
            file,
            board,
            rooms,
        }: Self::Door<'d, X>,
        place: &'d mut Self::Place,
        ring: &mut queue::Ring<'d, K>,
        _: &mut H,
    ) -> Result<Self::Kinds, conn::Miss> {
        use crate::fiber::{mux::Mux, talk::Host};
        use dope_manifold::keep::Stock;
        use std::os::fd::AsFd as _;
        let slot = ring.files(1).ok_or(conn::Miss::Files)?.at(0);
        ring.install(slot, file.as_fd()).map_err(conn::Miss::Pool)?;
        let pages = post::Rooms::new::<Mux<'_, I, O, H::Log, S, ROWS>>(Self::PAGES, Self::SENDS);
        let mut host = Host {
            stock: Stock::new(S * ROWS as usize),
            places: S,
            waits: rc::Rc::default(),
            board,
            log: marker::PhantomData,
        };
        let rooms = rooms.insert(pages.map_err(conn::Miss::Pool)?);
        let mux = Mux {
            point: point.of(),
            is_heard: false,
        };
        let posts = rooms.mount(place, ring, slot, mux, &mut host)?;
        Ok(fiber::Keeper {
            posts,
            host,
            program: marker::PhantomData,
        })
    }
}
