use crate::native::serve;
use dope::timer;
use dope_manifold::{conn, desk, io};
use std::{fmt, net, num, sync};

#[derive(Clone, Copy, Debug)]
pub(super) enum Fault {
    Desk(desk::Miss),
    Tls(dope_tls::Fault),
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Desk(miss) => miss.fmt(f),
            Self::Tls(fault) => fault.fmt(f),
        }
    }
}

impl From<desk::Miss> for Fault {
    fn from(miss: desk::Miss) -> Self {
        Self::Desk(miss)
    }
}

impl From<dope_tls::Fault> for Fault {
    fn from(fault: dope_tls::Fault) -> Self {
        Self::Tls(fault)
    }
}

pub(super) enum Lane {}

/// a pending request
type Asked<'d> = (desk::Tag<'d, Lane>, num::NonZeroU16);

pub(super) struct Caller<'d>(Option<Asked<'d>>);

impl desk::Pool for Lane {
    type Query = num::NonZeroU16;
    type Reply = ();
    type Pin = ();
    type Own = ();
    type Fault = Fault;
    const DEPTH: usize = 1;
    const ENDLESS: bool = false;
    const MOST: u32 = 0;
    const UP: usize = 0;
    const WARM: bool = false;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(8_000), timer::Span::ms(10_000));

    fn most(n: &Self::Query) -> u32 {
        n.get().into()
    }
}

impl<'d> conn::Kind<'d> for Lane {
    type Protocol = dope_tls::Wire<'d, dope_tls::Client, Caller<'d>>;
    type Intake = conn::Own<2>;
    type Pace = serve::Start;
    type Door = desk::Dial<'d, Self>;
    const BESIDE: bool = true;
}

impl<'d> desk::Carry<'d, Lane> for Caller<'d> {
    fn blame(cause: io::Cause<&io::Why>) -> Fault {
        match cause {
            io::Cause::Peer => Fault::Desk(desk::Miss::Lost),
            other => panic!("lane {other:?}"),
        }
    }
}

impl<'d> dope_tls::Secure<'d, dope_tls::Client> for Caller<'d> {
    fn tls(
        host: &mut serve::Host<'d>,
        _: &mut desk::Lane<'d, Lane>,
        _: u8,
    ) -> Option<dope_tls::Client> {
        Some(host.client.clone())
    }
}

impl<'d> io::Protocol<'d> for Caller<'d> {
    type Host = serve::Host<'d>;
    type Hold = desk::Lane<'d, Lane>;
    type Work = ();
    type Load = &'static [u8];
    type Error = io::Why;
    const RX: usize = 4096;
    const TX: usize = 2;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(host: &mut Self::Host, _: &mut Self::Hold, from: io::Origin<'_>) -> Self {
        assert_eq!(
            from.leaf,
            Some(&*host.leaf),
            "the certificate of the server"
        );
        Self(None)
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn {
            host, hold, mut io, ..
        }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, Self::Error> {
        use dope_manifold::desk::Next;
        if let Some((_, n)) = &self.0 {
            let count = usize::from(n.get());
            let mut input = io.input();
            if input.bytes().len() < count {
                return Ok(io.read());
            }
            let (tag, _) = self.0.take().expect("asked");
            assert!(tag.open(&mut host.pool).part(&mut input, count).is_ok());
            tag.done(&mut host.pool, ());
        }
        if let Some(Next::Query(pull)) = hold.pull(&mut host.pool, io.wake()) {
            let asked = pull.mark(usize::MAX);
            let bytes = asked.1.get().to_be_bytes();
            io.space().put(&bytes).map_err(|s| s.why())?;
            self.0 = Some(asked);
            return Ok(io.read());
        }
        Ok(io.rest())
    }
}

pub(super) fn accept(
    listener: &net::TcpListener,
    config: &sync::Arc<rustls::ServerConfig>,
) -> rustls::StreamOwned<rustls::ServerConnection, net::TcpStream> {
    use crate::native::LIMIT;
    use std::time::Instant;
    let start = Instant::now();
    let sock = loop {
        use std::io::ErrorKind;
        match listener.accept() {
            Ok((sock, _)) => break sock,
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                use std::{thread::park_timeout, time::Duration};
                assert!(start.elapsed() < LIMIT, "no dial");
                park_timeout(Duration::from_millis(1));
            }
            Err(e) => panic!("accept {e}"),
        }
    };
    sock.set_nonblocking(false).expect("blocking");
    sock.set_read_timeout(Some(LIMIT)).expect("timeout");
    sock.set_nodelay(true).expect("nodelay");
    rustls::StreamOwned::new(
        rustls::ServerConnection::new(config.clone()).expect("peer"),
        sock,
    )
}
