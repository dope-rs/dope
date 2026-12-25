use aws_lc_rs::aead;
use dope::queue;
use dope_manifold::{
    io::{self, layer},
    worker,
};
use o3::data::bytes;
use rustls::server;
use std::{convert, io::Write as _};

const HEAD: usize = 5;
const AROUND: usize = HEAD + 1 + 16;

/// a key, what its numbers begin with, and the next number
struct Key(aead::LessSafeKey, u128, u64);

/// records made outside of `dope-tls`: TLS 1.3, AES-128, no KeyUpdate
struct Own {
    come: Key,
    gone: Key,
}

/// one record a turn
struct Go<'t, O> {
    key: &'t mut Key,
    out: &'t mut O,
    page: &'t mut Vec<u8>,
    wrote: u32,
    is_fin: bool,
}

type Tls<'d> = dope_tls::Server<'d, Own>;

/// sends back what it gets
struct Back;

impl Key {
    fn next(&mut self) -> aead::Nonce {
        use crate::records::nonce;
        self.2 += 1;
        nonce(self.1 ^ u128::from(self.2 - 1))
    }
}

impl layer::Maker<server::UnbufferedServerConnection> for Own {
    type Records = Self;

    fn make(conn: server::UnbufferedServerConnection) -> Result<Self, rustls::Error> {
        let (secrets, _) = conn.dangerous_into_kernel_connection()?;
        let [come, gone] = [secrets.rx, secrets.tx].map(|(seq, secret)| {
            use crate::records;
            let (key, base) = records::key((0, secret));
            Key(key, base, seq)
        });
        Ok(Self { come, gone })
    }
}

impl layer::Records for Own {
    type Error = rustls::Error;
    type Page = Vec<u8>;
    type Out<'t, 'w, 's, O, L>
        = Go<'t, O>
    where
        Self: 't,
        O: io::Out<'w, L> + 't,
        L: AsRef<[u8]> + Clone + 't;

    fn next<O>(
        &mut self,
        wire: &mut io::Io<'_, '_, O>,
        text: &mut io::Joined,
        _: &mut Vec<u8>,
    ) -> Result<layer::Look, rustls::Error> {
        let bytes = &mut wire.input.get_mut()[text.end()..];
        let Some((&mut head @ [.., high, low], rest)) = bytes.split_first_chunk_mut::<HEAD>()
        else {
            return Ok(layer::Look::None);
        };
        let size = usize::from(u16::from_be_bytes([high, low]));
        let is_last = size == rest.len();
        let Some(body) = rest.get_mut(..size) else {
            return Ok(layer::Look::None);
        };
        let nonce = self.come.next();
        let plain = (self.come.0).open_in_place(nonce, aead::Aad::from(head), body);
        let plain = plain.or(Err(rustls::Error::DecryptError))?;
        let kind = plain.last().copied();
        let count = plain.len() - 1;
        if kind == Some(21) {
            text.pass(HEAD + size);
            return Ok(layer::Look::Over);
        }
        text.join(&mut wire.input, HEAD..HEAD + count, HEAD + size);
        Ok(if is_last {
            layer::Look::Last
        } else {
            layer::Look::More
        })
    }

    fn flush<'w, O, L>(&mut self, _: &mut io::Io<'w, '_, O>) -> Result<layer::Said, rustls::Error>
    where
        O: io::Out<'w, L>,
    {
        Ok(layer::Said::Nothing)
    }

    fn close<'w, O, L>(&mut self, wire: &mut io::Io<'w, '_, O>) -> Result<(), io::Step>
    where
        O: io::Out<'w, L>,
    {
        self.gone.seal(&mut wire.out, &[1, 0], 21)
    }

    fn go<'t, 'w, 's, O, L>(
        &'t mut self,
        _: &'t io::Seen<'t, 't>,
        out: &'t mut O,
        page: &'t mut Vec<u8>,
    ) -> Self::Out<'t, 'w, 's, O, L>
    where
        O: io::Out<'w, L>,
        L: AsRef<[u8]> + Clone + 't,
    {
        page.resize(256, 0);
        Go {
            key: &mut self.gone,
            out,
            page,
            wrote: 0,
            is_fin: false,
        }
    }
}

impl Key {
    fn seal<'w, L, O>(&mut self, out: &mut O, text: &[u8], kind: u8) -> Result<(), io::Step>
    where
        O: io::Out<'w, L>,
    {
        let mut space = out.space();
        let Ok(place) = space.cut(AROUND + text.len()) else {
            return Err(io::Step::Room);
        };
        let (head, body) = place.split_at_mut(HEAD);
        head.copy_from_slice(&[23, 3, 3, 0, text.len() as u8 + 17]);
        let (plain, tag) = body.split_at_mut(text.len() + 1);
        plain[..text.len()].copy_from_slice(text);
        plain[text.len()] = kind;
        let nonce = self.next();
        let made = (self.0).seal_in_place_separate_tag(nonce, aead::Aad::from(&*head), plain);
        tag.copy_from_slice(made.expect("seal").as_ref());
        Ok(())
    }
}

impl<'w, 's, L: AsRef<[u8]> + Clone, O: io::Out<'w, L>> io::Out<'s, L> for Go<'_, O> {
    fn space(&mut self) -> queue::Space<'_> {
        queue::Space::new(self.page, &mut self.wrote)
    }

    fn near(&mut self, _: usize) -> queue::Space<'_> {
        io::Out::<L>::space(self)
    }

    fn send(&mut self, mut text: io::Text<'_, 's, L>) -> Result<(), io::Step> {
        text.copy(io::Out::<L>::space(self)).or(Err(io::Step::Room))
    }

    fn frame<const N: usize>(
        &mut self,
        rest: &mut bytes::Rest<L>,
        most: usize,
    ) -> Result<(&mut [u8; N], usize), queue::Full> {
        io::Text::Load(rest).frame(io::Out::<L>::space(self), most)
    }

    fn tide(&mut self) -> io::Tide {
        self.out.tide()
    }

    fn fin(&mut self) {
        self.is_fin = true;
    }
}

impl<'w, 's, L: AsRef<[u8]> + Clone, O: io::Out<'w, L>> layer::Way<'s, L> for Go<'_, O> {
    type Error = rustls::Error;

    fn end(self) -> Result<layer::Went, rustls::Error> {
        let text = &self.page[..self.wrote as usize];
        if !text.is_empty() && self.key.seal(self.out, text, 23).is_err() {
            return Err(rustls::Error::EncryptError);
        }
        Ok(layer::Went {
            wrote: self.wrote != 0,
            fin: self.is_fin,
        })
    }
}

struct Host<'d>(Tls<'d>);

impl worker::Host for Host<'_> {
    type Log = ();
}

impl<'d> layer::Secure<'d, Tls<'d>> for Back {
    fn tls(host: &mut Host<'d>, (): &mut (), _: u8) -> Option<Tls<'d>> {
        Some(host.0.clone())
    }
}

impl<'d> io::Protocol<'d> for Back {
    type Host = Host<'d>;
    type Hold = ();
    type Work = ();
    type Load = Vec<u8>;
    type Error = convert::Infallible;
    const RX: usize = 4096;
    const TX: usize = 4096;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Host<'d>, (): &mut (), _: io::Origin<'_>) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Vec<u8>>>(
        &mut self,
        io::Turn { io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, Self::Error> {
        let bytes = wire.input.bytes();
        let count = bytes.len();
        if wire.out.space().put(bytes).is_err() {
            return Ok(wire.out.tide().full().into());
        }
        wire.input.take(count);
        Ok(if wire.seen.ended {
            io::Step::Close.into()
        } else {
            io::Step::Read.into()
        })
    }
}

/// a layer from outside gets the connection when its handshake is over, and rustls reads what it makes
#[test]
fn outside() {
    use crate::{
        Row,
        peer::{Pair, read, send},
    };
    use dope::wake::Bell;
    use dope_tls::Line;
    let bell = Bell::new().expect("bell");
    let line = Line::new();
    let pair = Pair::aes();
    let mut config = pair.server.clone();
    config.enable_secret_extraction = false;
    let mut host = Host(Tls::new(config, &line));
    type Wire<'d> = dope_tls::Wire<'d, Tls<'d>, Back>;
    let mut row = Row::<Wire<'_>>::new(&mut host, bell.wake(0), 65536, ());
    let mut conn = pair.peer(false);
    while conn.is_handshaking() || conn.wants_write() {
        row.wire.input.land(&send(&mut conn));
        row.step(&mut host);
        read(&mut conn, &row.wire.output.send(65536));
    }
    for word in ["one", "two", "three"] {
        for part in [word, " more"] {
            conn.writer().write_all(part.as_bytes()).expect("text");
            row.wire.input.land(&send(&mut conn));
        }
        use crate::peer::sizes;
        assert_eq!(row.step(&mut host), io::Step::Read);
        let bytes = row.wire.output.send(65536);
        assert_eq!(sizes(&bytes).len(), 1);
        assert_eq!(read(&mut conn, &bytes), [word, " more"].concat().as_bytes());
    }
    conn.send_close_notify();
    row.wire.input.land(&send(&mut conn));
    assert_eq!(row.step(&mut host), io::Step::Close);
    let bytes = row.wire.output.send(65536);
    conn.read_tls(&mut &bytes[..]).expect("bytes");
    assert!(conn.process_new_packets().expect("said").peer_has_closed());
}
