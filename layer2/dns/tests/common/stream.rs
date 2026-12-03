use dope::core::dope_sys::io::reactor::event;
use std::{cell::Cell, mem, net::SocketAddr, task::Poll};

use dope::{
    core::{
        driver::{life, route::KeyTag, schedule::clock::Deadline},
        executor::{root, session::Session},
    },
    manifold::service::discover::{self, RefreshAt as _},
};
use dope_dns::{Report, Resolver, Target, lookup::refresh};
use dope_test::harness::{
    peer::{self, Stream, TcpAcceptor, udp},
    scenario::TIMEOUT,
};

use crate::common::{
    refresh::{
        ADDRESSES, Advance, DATAGRAM_ROUTE, Failure, LANES, Resolution, Run, STREAM_ROUTE,
        server::{self, Stub},
    },
    socket,
};

#[derive(Clone, Copy)]
enum Stage {
    Datagrams(u8),
    Queries(SocketAddr, bool),
    Waiting,
    Replies(bool),
    Done,
}

pub struct Server<'peer> {
    listener: TcpAcceptor<'peer>,
    udp: udp::Socket<'peer>,
    fallback: TcpAcceptor<'peer>,
    socket: udp::Socket<'peer>,
    stream: Option<Connection<'peer>>,
    queries: [Vec<u8>; 2],
    stage: Stage,
}

impl<'peer> Server<'peer> {
    pub fn new() -> Result<(Self, [SocketAddr; 2]), server::Failure> {
        let (address, listener, udp) = socket::bind().map_err(server::Failure::Io)?;
        let (other, fallback, socket) = socket::bind().map_err(server::Failure::Io)?;
        let udp = udp::Socket::try_adopt(udp).map_err(server::Failure::Io)?;
        let socket = udp::Socket::try_adopt(socket).map_err(server::Failure::Io)?;
        udp.nonblock(true);
        socket.nonblock(true);
        Ok((
            Self {
                listener: TcpAcceptor::try_adopt(listener).map_err(server::Failure::Io)?,
                udp,
                fallback: TcpAcceptor::try_adopt(fallback).map_err(server::Failure::Io)?,
                socket,
                stream: None,
                queries: [Vec::new(), Vec::new()],
                stage: Stage::Datagrams(0),
            },
            [other, address],
        ))
    }

    fn poll(&mut self) -> Result<bool, server::Failure> {
        match self.stage {
            Stage::Datagrams(round) => {
                let socket = if round < 2 { &self.socket } else { &self.udp };
                let mut packet = [0; 512];
                let (len, peer) = match socket.recv_from(&mut packet) {
                    Ok(value) => value,
                    Err(peer::Error::Syscall(error)) if error.is_block() || error.is_intr() => {
                        return Ok(false);
                    }
                    Err(error) => return Err(server::Failure::Io(error)),
                };
                let mut reply = Stub::truncated(&packet[..len]).ok_or(server::Failure::Packet)?;
                if round < 2 {
                    reply[2..4].copy_from_slice(&0x8185u16.to_be_bytes());
                }
                socket.send_to(&reply, peer).map_err(server::Failure::Io)?;
                self.stage = if round == 3 {
                    Stage::Queries(peer, false)
                } else {
                    Stage::Datagrams(round + 1)
                };
                return Ok(false);
            }
            Stage::Waiting => return Ok(true),
            Stage::Done => return Ok(false),
            Stage::Queries(_, _) | Stage::Replies(_) => {}
        }
        if self.stream.is_none() {
            let Some(stream) = self.listener.try_accept().map_err(server::Failure::Io)? else {
                return Ok(false);
            };
            self.stream = Some(Connection::new(stream));
        }
        let Some(stream) = &mut self.stream else {
            unreachable!("stream")
        };
        match stream.poll()? {
            Poll::Pending => {}
            Poll::Ready(Event::Closed(error)) => return Err(server::Failure::Io(error)),
            Poll::Ready(Event::Query(query)) => {
                let Stage::Queries(peer, second) = self.stage else {
                    unreachable!("query")
                };
                self.queries[usize::from(second)] = query;
                if second {
                    self.udp.send_to(&[0], peer).map_err(server::Failure::Io)?;
                    self.stage = Stage::Waiting;
                    return Ok(true);
                }
                self.stage = Stage::Queries(peer, true);
            }
            Poll::Ready(Event::Written) => {
                let Stage::Replies(second) = self.stage else {
                    unreachable!("reply")
                };
                self.stage = if second {
                    Stage::Done
                } else {
                    stream.reply(mem::take(&mut self.queries[1]))?;
                    Stage::Replies(true)
                };
            }
        }
        Ok(false)
    }
}

struct Until<'a, 'peer> {
    server: &'a mut Server<'peer>,
    run: &'a Run,
}

impl<'d> root::Root<'d> for Until<'_, '_> {
    type Output = Result<bool, Advance>;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, wake, _, _) = context.into_parts();
        let this = this.get_mut();
        if let Some(error) = this.run.fault.take() {
            return Poll::Ready(Err(error));
        }
        if this.run.changes.get() != 0 {
            return Poll::Ready(if matches!(this.server.stage, Stage::Done) {
                Ok(true)
            } else {
                Err(Advance::Signal(server::Failure::Phase))
            });
        }
        match this.server.poll() {
            Ok(true) => Poll::Ready(Ok(false)),
            Err(error) => Poll::Ready(Err(Advance::Signal(error))),
            Ok(false) => {
                wake.wake();
                Poll::Pending
            }
        }
    }
}

impl<'peer> Server<'peer> {
    pub fn run<
        'env: 'd,
        'life,
        's: 'life,
        'd: 's,
        R: Report,
        N: event::Report<Event = crate::common::Reported>,
    >(
        self,
        owner: Resolver<
            'life,
            's,
            'd,
            KeyTag<DATAGRAM_ROUTE>,
            KeyTag<STREAM_ROUTE>,
            LANES,
            ADDRESSES,
            R,
        >,
        core: &mut life::Core<'env, 'd, (), N>,
    ) -> Result<(), Failure> {
        let target = Target::parse("service.example:443").map_err(Failure::Target)?;
        let run = Run::new(false, 1);
        let now = core.driver().driver_ref().clock().now();
        let (result, ()) = Session::lend(core, owner, |core, head| {
            let resolver = head.root_client();
            let mut session = match Session::admit(core, head, Some(now.into())) {
                Ok(session) => session,
                Err(done) => return (done, ()),
            };
            let mut query = match resolver
                .discovery::<refresh::Transport>(session.driver().state_token(), target)
            {
                Ok(query) => query,
                Err(error) => return (session.reject(error), ()),
            };
            query.refresh_at(now, discover::Reason::Startup);
            let next = Cell::new(Some(now.into()));
            let app = Resolution {
                discovery: query,
                run: &run,
                next: &next,
            };
            let done = session.with_at_for(app, TIMEOUT, |app| {
                let mut server = self;
                let now = Deadline::from(now);
                loop {
                    let done = app
                        .drive_on(
                            (now, TIMEOUT),
                            Until {
                                server: &mut server,
                                run: &run,
                            },
                        )
                        .map_err(Advance::Drive)??;
                    if let Some(error) = run.fault.take() {
                        return Err(error);
                    }
                    if done {
                        break;
                    }
                    let Some(stream) = &mut server.stream else {
                        unreachable!("stream")
                    };
                    stream
                        .reply(mem::take(&mut server.queries[0]))
                        .map_err(Advance::Signal)?;
                    server.stage = Stage::Replies(false);
                }
                match server
                    .fallback
                    .try_accept()
                    .map_err(server::Failure::Io)
                    .map_err(Advance::Signal)?
                {
                    None => Ok(()),
                    Some(_) => Err(Advance::Signal(server::Failure::Peer)),
                }
            });
            (done, ())
        });
        match result {
            Ok(Ok(())) => match run.fault.take() {
                Some(error) => Err(Failure::Advance(error)),
                None => Ok(()),
            },
            Ok(Err(error)) => Err(Failure::Advance(error)),
            Err(error) => Err(Failure::from(error)),
        }
    }
}

enum Frame {
    Prefix([u8; 2], usize),
    Query(Vec<u8>, usize),
    Reply([u8; 2], Vec<u8>, usize),
}

pub(super) enum Event {
    Query(Vec<u8>),
    Written,
    Closed(peer::Error),
}

pub(super) struct Connection<'peer> {
    stream: Stream<'peer>,
    frame: Frame,
}

impl<'peer> Connection<'peer> {
    pub(super) fn new(stream: Stream<'peer>) -> Self {
        stream.nonblock(true);
        Self {
            stream,
            frame: Frame::Prefix([0; 2], 0),
        }
    }

    pub(super) fn reply(&mut self, query: Vec<u8>) -> Result<(), server::Failure> {
        let reply = Stub::answer(&query, 0, &[30], false).ok_or(server::Failure::Packet)?;
        let len = u16::try_from(reply.len()).map_err(server::Failure::Length)?;
        self.frame = Frame::Reply(len.to_be_bytes(), reply, 0);
        Ok(())
    }

    pub(super) fn poll(&mut self) -> Result<Poll<Event>, server::Failure> {
        match self.advance() {
            Err(server::Failure::Io(peer::Error::Syscall(error)))
                if error.is_block() || error.is_intr() =>
            {
                Ok(Poll::Pending)
            }
            result => result,
        }
    }

    fn advance(&mut self) -> Result<Poll<Event>, server::Failure> {
        match &mut self.frame {
            Frame::Prefix(prefix, read) => {
                let count = self
                    .stream
                    .read(&mut prefix[*read..])
                    .map_err(server::Failure::Io)?;
                if count == 0 {
                    return Ok(Poll::Ready(Event::Closed(peer::Error::UnexpectedEof)));
                }
                *read += count;
                if *read == prefix.len() {
                    let len = usize::from(u16::from_be_bytes(*prefix));
                    if len == 0 {
                        return Err(server::Failure::Packet);
                    }
                    self.frame = Frame::Query(vec![0; len], 0);
                }
            }
            Frame::Query(query, read) => {
                let count = self
                    .stream
                    .read(&mut query[*read..])
                    .map_err(server::Failure::Io)?;
                if count == 0 {
                    return Err(server::Failure::Io(peer::Error::UnexpectedEof));
                }
                *read += count;
                if *read == query.len() {
                    let query = mem::take(query);
                    self.frame = Frame::Prefix([0; 2], 0);
                    return Ok(Poll::Ready(Event::Query(query)));
                }
            }
            Frame::Reply(prefix, reply, sent) => {
                let write = if *sent < prefix.len() {
                    self.stream.writev(&[&prefix[*sent..], reply])
                } else {
                    self.stream.write(&reply[*sent - prefix.len()..])
                };
                let count = match write {
                    Ok(0) => return Err(server::Failure::Io(peer::Error::WriteZero)),
                    Ok(count) => count,
                    Err(peer::Error::Syscall(error))
                        if error.is_pipe()
                            || error.is_aborted()
                            || error.is_reset()
                            || error.is_not_connected() =>
                    {
                        return Ok(Poll::Ready(Event::Closed(peer::Error::Syscall(error))));
                    }
                    Err(error) => return Err(server::Failure::Io(error)),
                };
                *sent += count;
                if *sent == prefix.len() + reply.len() {
                    self.frame = Frame::Prefix([0; 2], 0);
                    return Ok(Poll::Ready(Event::Written));
                }
            }
        }
        Ok(Poll::Pending)
    }
}
