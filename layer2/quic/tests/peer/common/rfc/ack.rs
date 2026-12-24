use std::ops;

/// an ACK frame, highest range first
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Ack {
    pub(crate) delay: u64,
    pub(crate) runs: Vec<ops::Range<u64>>,
}

impl Ack {
    pub(crate) fn top(&self) -> u64 {
        self.runs[0].end - 1
    }

    pub(crate) fn write(&self, out: &mut Vec<u8>) {
        use crate::common::rfc::number::put;
        let (first, rest) = self.runs.split_first().expect("a run");
        put(out, 2);
        for value in [first.end - 1, self.delay, rest.len() as u64] {
            put(out, value);
        }
        put(out, first.end - first.start - 1);
        let mut low = first.start;
        for run in rest {
            put(out, low - run.end - 1);
            put(out, run.end - run.start - 1);
            low = run.start;
        }
    }

    pub(super) fn read(input: &mut &[u8]) -> Self {
        use crate::common::rfc::number::short;
        let [top, delay, count] = [(); 3].map(|()| short(input));
        let mut runs = Vec::new();
        runs.push(top - short(input)..top + 1);
        for _ in 0..count {
            let end = runs[runs.len() - 1].start - short(input) - 1;
            runs.push(end - 1 - short(input)..end);
        }
        Self { delay, runs }
    }
}
