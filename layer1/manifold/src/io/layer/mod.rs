use crate::io;

mod client;
mod fault;
mod lend;
mod missed;
pub mod peer;
mod refused;
mod secure;
mod server;
mod why;

pub use client::Client;
pub use fault::Fault;
pub use lend::Lend;
pub use missed::Missed;
pub use refused::Refused;
pub use secure::Secure;
pub use server::Server;
pub use why::Why;

/// what the next record of the window held
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Look {
    /// none is complete
    None,
    /// text or nothing for us, and no byte is behind it
    Last,
    /// text or nothing for us
    More,
    /// the peer says that it sends no more
    Over,
}

/// what a layer has said of its own, such as an alert or a new key
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Said {
    Nothing,
    Words,
    /// there was no room; it says it again
    Owed,
}

/// what the inner protocol did with its output
#[derive(Clone, Copy, Debug)]
pub struct Went {
    /// its last record was sealed only now
    pub wrote: bool,
    /// it called `fin`
    pub fin: bool,
}

/// the output of the inner protocol for one turn
pub trait Way<'s, L>: io::Out<'s, L> {
    type Error;

    /// seals what is open; fails if the key seals nothing more
    fn end(self) -> Result<Went, Self::Error>;
}

/// who opens and makes the records of a connection, from the end of its handshake
pub trait Records: Sized {
    type Error;
    /// memory of the worker, borrowed for a turn
    type Page: Default;
    type Out<'t, 'w, 's, O, L>: Way<'s, L, Error = Self::Error>
    where
        Self: 't,
        O: io::Out<'w, L> + 't,
        L: AsRef<[u8]> + Clone + 't;

    /// opens the next record behind `text`, which its text joins
    fn next<O>(
        &mut self,
        wire: &mut io::Io<'_, '_, O>,
        text: &mut io::Joined,
        page: &mut Self::Page,
    ) -> Result<Look, Self::Error>;
    /// says what it has to say of its own, after a failed `next` the alert
    fn flush<'w, O, L>(&mut self, wire: &mut io::Io<'w, '_, O>) -> Result<Said, Self::Error>
    where
        O: io::Out<'w, L>;
    /// says that nothing more goes out
    fn close<'w, O, L>(&mut self, wire: &mut io::Io<'w, '_, O>) -> Result<(), io::Step>
    where
        O: io::Out<'w, L>;
    /// `seen` belongs to `out`, which is asked for more room with it
    fn go<'t, 'w, 's, O, L>(
        &'t mut self,
        seen: &'t io::Seen<'t, 't>,
        out: &'t mut O,
        page: &'t mut Self::Page,
    ) -> Self::Out<'t, 'w, 's, O, L>
    where
        O: io::Out<'w, L>,
        L: AsRef<[u8]> + Clone + 't;
}

/// whose records stand behind a handshake that ends with a `C`
pub trait Maker<C>: 'static {
    /// whether the handshake has to hand its secrets over
    const SECRETS: bool = true;
    /// whether there are records of TLS 1.2 too; without them the handshake offers 1.3 alone
    const OLD: bool = false;
    type Records: Records;

    /// takes over where the handshake has ended
    fn make(conn: C) -> Result<Self::Records, <Self::Records as Records>::Error>;
}
