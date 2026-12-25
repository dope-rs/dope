use crate::play;
use dope_sys::ring::{self, soft};
use std::net;

pub(super) struct Flight {
    pub(super) slot: u32,
    pub(super) what: play::What,
    pub(super) taken: soft::Taken,
    pub(super) told: bool,
}

impl Flight {
    /// `Err` with the opcode if it is not played
    pub(super) fn new(mut taken: soft::Taken) -> Result<Self, u8> {
        use dope_sys::{ring::soft::Disk, socket::How};
        use libc::MSG_DONTWAIT;
        let entry = ring::raw::Entry::from(&taken);
        let is_now = entry.options & MSG_DONTWAIT.cast_unsigned() != 0;
        let mut slot = entry.file.cast_unsigned();
        let what = match taken.call().expect("a peer") {
            soft::Call::Close(at) => {
                slot = at;
                play::What::Close
            }
            soft::Call::Disk(_, Disk::Read(..)) => play::What::Read,
            soft::Call::Disk(_, Disk::Write(..)) => play::What::Write,
            soft::Call::Cancel(_) | soft::Call::Disk(..) => return Err(entry.code),
            soft::Call::Flow(_, flow) => match flow {
                soft::Flow::Accept(guest) => {
                    slot = guest.into;
                    play::What::Accept
                }
                soft::Flow::Connect(_) => play::What::Connect,
                soft::Flow::Listen => play::What::Listen,
                soft::Flow::Mail(_) | soft::Flow::Send(_) if is_now => play::What::Now,
                soft::Flow::Option(..) => play::What::Set,
                soft::Flow::Untaken => play::What::Untaken,
                soft::Flow::Mail(message) => match message.view().expect("a segment").to {
                    Some(_) => play::What::Packets,
                    None => play::What::Send,
                },
                soft::Flow::Pick(_) => play::What::Pick,
                soft::Flow::Poll(_) => play::What::Poll,
                soft::Flow::Recv(_) => play::What::Recv,
                soft::Flow::Reset => play::What::Reset,
                soft::Flow::Send(_) => play::What::Send,
                soft::Flow::Shut(How::Both) => play::What::End,
                soft::Flow::Shut(_) => play::What::Shut,
                soft::Flow::Write(_) => play::What::Write,
            },
        };
        Ok(Self {
            slot,
            what,
            taken,
            told: false,
        })
    }

    pub(super) fn entry(&self) -> ring::raw::Entry {
        (&self.taken).into()
    }

    pub(super) fn answer(
        self,
        value: i32,
        flags: u32,
    ) -> (Option<ring::raw::Return>, Option<Self>) {
        let (row, rest) = self.taken.answer(value, flags);
        (row, rest.map(|taken| Self { taken, ..self }))
    }

    pub(super) fn after(&self, end: play::What) -> i32 {
        use libc::{ECONNRESET, EINVAL, EPIPE, POLLHUP};
        match self.what {
            play::What::Accept => -EINVAL,
            play::What::Poll => i32::from(POLLHUP),
            _ if end == play::What::Reset => -ECONNRESET,
            play::What::Recv | play::What::Pick | play::What::Listen => 0,
            _ => -EPIPE,
        }
    }

    pub(super) fn fits(&self, slot: u32, kinds: &[play::What]) -> bool {
        self.slot == slot && kinds.contains(&self.what)
    }

    pub(super) fn room(&mut self) -> Option<&mut [u8]> {
        match self.taken.call() {
            Ok(soft::Call::Flow(_, soft::Flow::Recv(room))) => Some(room),
            _ => None,
        }
    }

    /// which option it sets, and to what
    pub(super) fn bound(&mut self) -> Result<(play::Bound, u32), play::What> {
        use libc::{IPPROTO_TCP, SO_RCVBUF, SO_SNDBUF, SOL_SOCKET, c_int};
        const WINDOW: c_int = 10;
        let Ok(soft::Call::Flow(_, soft::Flow::Option(name, value))) = self.taken.call() else {
            return Err(self.what);
        };
        let bound = match name {
            [SOL_SOCKET, SO_RCVBUF] => play::Bound::Come,
            [IPPROTO_TCP, WINDOW] => play::Bound::Open,
            [SOL_SOCKET, SO_SNDBUF] => play::Bound::Gone,
            _ => return Err(self.what),
        };
        Ok((bound, value.cast_unsigned()))
    }

    pub(super) fn greet(&mut self, name: &[u8]) -> Result<(), play::What> {
        let Ok(soft::Call::Flow(_, soft::Flow::Accept(guest))) = self.taken.call() else {
            return Err(self.what);
        };
        guest.greet(name);
        Ok(())
    }

    pub(super) fn peer(&mut self) -> Result<net::SocketAddr, play::What> {
        let Ok(soft::Call::Flow(_, soft::Flow::Connect(to))) = self.taken.call() else {
            return Err(self.what);
        };
        Ok(to.into_std().expect("internet"))
    }

    pub(super) fn read(&mut self, most: usize) -> Result<Vec<u8>, play::What> {
        let mut bytes = match self.taken.call() {
            Ok(soft::Call::Flow(_, soft::Flow::Send(bytes))) => bytes.to_vec(),
            Ok(soft::Call::Flow(_, soft::Flow::Mail(message))) => {
                let view = message.view().expect("a segment");
                view.parts.iter().flat_map(|part| part.to_vec()).collect()
            }
            _ => return Err(self.what),
        };
        bytes.truncate(most);
        Ok(bytes)
    }

    pub(super) fn batch(&mut self) -> Result<play::Batch, play::What> {
        use dope_sys::socket::addr::Internet;
        let Ok(soft::Call::Flow(_, soft::Flow::Mail(message))) = self.taken.call() else {
            return Err(self.what);
        };
        let view = message.view().expect("a segment");
        let width = view.width.map(|width| usize::from(width.get()));
        let chunks = view
            .parts
            .iter()
            .flat_map(|part| part.chunks(width.unwrap_or(part.len())));
        let to = view.to.expect("destination");
        Ok(play::Batch {
            to: Internet::parse(to.as_bytes()).expect("destination"),
            parts: view.parts.len(),
            packets: chunks
                .map(|chunk| (chunk.as_ptr().addr(), chunk.to_vec()))
                .collect(),
        })
    }
}
