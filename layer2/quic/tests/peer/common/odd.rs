use dope::wake;
use dope_manifold::io;
use dope_quic::app;

#[derive(Default)]
pub(crate) struct Odd<'d> {
    /// turns of T, W and X
    pub(crate) turns: u32,
    /// lost edits and unexpected ends of input
    pub(crate) lies: u32,
    pub(crate) rings: Vec<wake::Wake<'d>>,
}

#[derive(Default)]
pub(crate) struct Work {
    /// T stops and waits for reset, U spends per byte, W waits for stop or reset, X checks edits until FIN
    pub(crate) kind: u8,
    taken: usize,
    marked: usize,
}

impl Work {
    pub(crate) fn read<'d, I: io::Io<'d, Peer = ()>>(
        &self,
        pipe: &mut I,
        got: &mut Vec<u8>,
        count: usize,
    ) -> Result<(), io::Stall<I::Brand>> {
        if self.kind == b'U' {
            for _ in 0..count {
                got.extend_from_slice(pipe.input().take(1).expect("one input byte"));
                pipe.spend()?;
            }
        } else if let Some(bytes) = pipe.input().take(count) {
            got.extend_from_slice(bytes);
        }
        Ok(())
    }

    pub(crate) fn hear(&mut self, bytes: &[u8]) {
        if let (0, [b'o', b'd', b'd', kind, ..]) = (self.kind, bytes) {
            self.kind = *kind;
        }
    }
}

impl<'d> Odd<'d> {
    pub(crate) fn turn<I: io::Io<'d, Peer = ()>>(
        &mut self,
        work: &mut Work,
        hold: &mut app::Hold,
        mut pipe: I,
    ) -> io::Answer<I> {
        self.turns += 1;
        self.rings.push(pipe.wake());
        let ended = pipe.is_ended();
        let mut input = pipe.input();
        let bytes = input.get_mut();
        let count = bytes.len();
        let old = bytes.get(..work.marked);
        let is_same = old.is_some_and(|old| old.iter().all(|byte| byte & 0x80 != 0));
        self.lies += u32::from(!is_same);
        for byte in bytes {
            *byte |= 0x80;
        }
        let most = if work.taken == 0 { 1 } else { count };
        assert!(input.take(most).is_some(), "input");
        work.taken += most;
        work.marked = count - most;
        if work.kind == b'X' && !ended {
            return pipe.read();
        }
        self.lies += u32::from(work.kind != b'X' && ended);
        if work.kind == b'T' && self.turns == 1 {
            hold.stop(5u8.into());
            work.marked = 0;
            return pipe.wait();
        }
        if work.kind == b'W' {
            return pipe.wait();
        }
        let said = pipe.space().put(b"early");
        assert!(said.is_ok(), "room");
        pipe.close()
    }
}
