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
    pub(crate) fn read<O>(
        &self,
        pipe: &mut io::Io<'_, '_, O>,
        got: &mut Vec<u8>,
        count: usize,
    ) -> Result<(), io::Step> {
        if self.kind == b'U' {
            for _ in 0..count {
                got.extend_from_slice(pipe.input.take(1).expect("one input byte"));
                pipe.units.spend().or(Err(io::Step::Spent))?;
            }
        } else if let Some(bytes) = pipe.input.take(count) {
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
    pub(crate) fn turn<'w, L, O: io::Out<'w, L>>(
        &mut self,
        work: &mut Work,
        hold: &mut app::Hold,
        pipe: &mut io::Io<'w, 'd, O>,
    ) -> io::Step {
        self.turns += 1;
        self.rings.push(pipe.seen.wake());
        let ended = pipe.seen.ended;
        let bytes = pipe.input.get_mut();
        let count = bytes.len();
        let old = bytes.get(..work.marked);
        let is_same = old.is_some_and(|old| old.iter().all(|byte| byte & 0x80 != 0));
        self.lies += u32::from(!is_same);
        for byte in bytes {
            *byte |= 0x80;
        }
        let most = if work.taken == 0 { 1 } else { count };
        assert!(pipe.input.take(most).is_some(), "input");
        work.taken += most;
        work.marked = count - most;
        if work.kind == b'X' && !ended {
            return io::Step::Read;
        }
        self.lies += u32::from(work.kind != b'X' && ended);
        if work.kind == b'T' && self.turns == 1 {
            hold.stop(5u8.into());
            work.marked = 0;
            return io::Step::Wait;
        }
        if work.kind == b'W' {
            return io::Step::Wait;
        }
        let said = pipe.out.space().put(b"early");
        assert!(said.is_ok(), "room");
        io::Step::Close
    }
}
