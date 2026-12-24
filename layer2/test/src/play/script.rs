use crate::play;
use dope::timer;
use std::{collections, fmt, mem, ops};

enum Step {
    Pair(Vec<u8>, Vec<u8>),
    Pause(u64),
    Take,
}

/// a scripted peer: expects the bytes of each step, then replies in pieces
pub struct Script {
    net: play::Net,
    slot: u32,
    steps: Vec<Step>,
    at: usize,
    done: usize,
    start: Option<timer::Tick>,
    sent: collections::VecDeque<u8>,
}

impl Script {
    pub fn new(net: &play::Net, slot: u32) -> Self {
        Self {
            net: net.clone(),
            slot,
            steps: Vec::new(),
            at: 0,
            done: 0,
            start: None,
            sent: collections::VecDeque::new(),
        }
    }

    /// nothing may be sent for `ms`
    pub fn pause(&mut self, ms: u64) {
        self.steps.push(Step::Pause(ms));
    }

    /// `turn` returns the next send to its caller
    pub fn take(&mut self) {
        self.steps.push(Step::Take);
    }

    /// expects `send`, then replies `reply`; both empty: hangs up
    pub fn step(&mut self, send: impl Into<Vec<u8>>, reply: impl Into<Vec<u8>>) {
        self.steps.push(Step::Pair(send.into(), reply.into()));
    }

    /// repeats the last `count` steps
    pub fn again(&mut self, count: usize) {
        self.at -= count;
    }

    /// whether unexpected bytes were sent
    pub fn is_busy(&self) -> bool {
        !self.sent.is_empty() || self.net.at(self.slot).is_flying(play::What::Send)
    }

    /// takes the unexpected bytes
    pub fn rest(&mut self) -> Vec<u8> {
        let line = self.net.at(self.slot);
        let mut rest: Vec<_> = mem::take(&mut self.sent).into();
        let sent = line
            .is_flying(play::What::Send)
            .then(|| line.sent(usize::MAX));
        for bytes in [Some(line.got()), sent].into_iter().flatten() {
            if rest.is_empty() {
                rest = bytes;
            } else {
                rest.extend(bytes);
            }
        }
        rest
    }

    /// advances the script, `Break` once it is over; `STRICT` forbids sends during a reply and after the last step
    pub fn turn<const STRICT: bool>(
        &mut self,
        now: timer::Tick,
        chunk: usize,
    ) -> ops::ControlFlow<(), Option<Vec<u8>>> {
        if self.sent.is_empty() {
            self.sent = self.rest().into();
        }
        let line = self.net.at(self.slot);
        if line.is_flying(play::What::Connect) {
            line.done(play::What::Connect);
        }
        let sent = &mut self.sent;
        let from = self.at;
        while let Some(step) = self.steps.get(self.at) {
            let elapsed = now.since(*self.start.get_or_insert(now)).get();
            let want = match step {
                Step::Pair(send, _) => &send[self.done.min(send.len())..],
                _ => &[][..],
            };
            assert!(
                elapsed <= 10_000,
                "stalled at {}, waiting for {} with {:?}",
                self.steps.len() - self.at,
                text(want),
                self.net.log()
            );
            if !want.is_empty() {
                let data = sent.make_contiguous();
                let n = data.len().min(want.len());
                assert!(
                    data[..n] == want[..n],
                    "sent {} for {}",
                    text(data),
                    text(want)
                );
                sent.drain(..n);
                self.done += n;
                if n < want.len() {
                    return ops::ControlFlow::Continue(None);
                }
            }
            let reply = match step {
                Step::Pair(send, reply) if !send.is_empty() && reply.is_empty() => None,
                Step::Pair(send, reply) => Some(&reply[self.done - send.len()..]),
                Step::Take if sent.is_empty() => return ops::ControlFlow::Continue(None),
                Step::Take => {
                    self.at += 1;
                    self.start = None;
                    return ops::ControlFlow::Continue(Some(mem::take(sent).into()));
                }
                Step::Pause(ms) => {
                    assert!(sent.is_empty(), "early send: {sent:?}");
                    if elapsed < *ms {
                        return ops::ControlFlow::Continue(None);
                    }
                    None
                }
            };
            if let Some(bytes) = reply {
                assert_ne!(chunk, 0, "empty chunk");
                assert!(!STRICT || sent.is_empty(), "early send: {sent:?}");
                let room = line.room();
                if room == 0 {
                    return ops::ControlFlow::Continue(None);
                }
                let n = room.min(chunk).min(bytes.len());
                line.bytes(&bytes[..n]);
                self.done += n;
                if n < bytes.len() {
                    return ops::ControlFlow::Continue(None);
                }
            }
            self.at += 1;
            self.done = 0;
            self.start = None;
        }
        assert!(!STRICT || sent.is_empty(), "unexpected send: {sent:?}");
        if self.at != from {
            return ops::ControlFlow::Continue(None);
        }
        if !STRICT {
            self.steps.clear();
            self.at = 0;
        }
        ops::ControlFlow::Break(())
    }
}

fn text(bytes: &[u8]) -> impl fmt::Display {
    bytes[..bytes.len().min(400)].escape_ascii()
}
