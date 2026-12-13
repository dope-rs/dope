use dope_core::executor::root::Runner as _;
use dope_core::{
    dope_sys::io::reactor::event::Report,
    executor::{self, session},
};
use std::time::Instant;

use crate::{
    harness::{GUARD, peer, signals::Progress},
    turn,
};

pub trait Reach {
    fn reach<G: Progress + ?Sized>(&mut self, gate: &G, want: u32);
    fn drain(&mut self, peer: &peer::Stream<'_>) -> Vec<u8>;
}

impl<'d, A, R, S> Reach for session::App<'_, '_, 'd, A, R, S>
where
    A: executor::raw::App<'d>,
    R: Report<Event = crate::Reported>,
    S: executor::Startup,
{
    #[track_caller]
    fn reach<G: Progress + ?Sized>(&mut self, gate: &G, want: u32) {
        let result = turn::TEST.try_wait(self, gate, want);
        assert!(result.is_ok(), "drive progress: {result:?}");
    }

    #[track_caller]
    fn drain(&mut self, peer: &peer::Stream<'_>) -> Vec<u8> {
        let started = Instant::now();
        let mut reply = Vec::new();
        let mut bytes = [0; 4096];
        loop {
            assert!(started.elapsed() < GUARD, "peer did not observe EOF");
            match peer.read(&mut bytes) {
                Ok(0) => return reply,
                Ok(count) => reply.extend_from_slice(&bytes[..count]),
                Err(error) => {
                    assert!(
                        matches!(&error, peer::Error::Syscall(error)
                            if error.is_block() || error.is_intr()),
                        "read peer: {error:?}"
                    );
                    assert!(self.run_turns((), turn::Step::new()).is_ok(), "drive peer");
                }
            }
        }
    }
}
