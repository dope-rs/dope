use crate::common::rfc;
use dope::timer;
use std::collections;

/// received packet numbers, and the arrival time of the highest
#[derive(Clone, Debug, Default)]
pub(crate) struct Seen {
    numbers: collections::BTreeSet<u64>,
    at: u64,
}

impl Seen {
    pub(crate) fn is_new(&self, number: u64) -> bool {
        !self.numbers.contains(&number)
    }

    pub(crate) fn note(&mut self, number: u64, now: timer::Tick) {
        if number >= self.next() {
            self.at = now.ns();
        }
        self.numbers.insert(number);
    }

    pub(crate) fn next(&self) -> u64 {
        self.numbers.last().map_or(0, |last| last + 1)
    }

    /// an ACK with up to `most` ranges
    pub(crate) fn ack(&self, most: usize, now: timer::Tick) -> Option<rfc::Ack> {
        use std::ops::Range;
        let mut runs = Vec::<Range<u64>>::new();
        for &number in self.numbers.iter().rev() {
            if let Some(run) = runs.last_mut()
                && run.start == number + 1
            {
                run.start = number;
            } else if runs.len() == most {
                break;
            } else {
                runs.push(number..number + 1);
            }
        }
        let delay = (now.ns() - self.at) / 8_000;
        (!runs.is_empty()).then_some(rfc::Ack { delay, runs })
    }
}
