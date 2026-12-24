use crate::play::flight;
use dope_sys::ring;
use std::{collections, mem, ops};

#[derive(Default)]
pub(super) struct Trace {
    asks: Vec<(String, ops::RangeInclusive<u32>, String)>,
    text: Vec<String>,
    ways: collections::BTreeSet<String>,
}

impl Trace {
    pub(super) fn ask(&mut self, flight: &mut flight::Flight) {
        use crate::play::What;
        use dope_sys::ring::raw::FIRST;
        let (entry, slot) = (flight.entry(), flight.slot);
        let bound = flight.bound().ok();
        let word = match flight.what {
            What::Pick if entry.is_many() => "stand".into(),
            What::Set => format!("{:?}", bound.expect("a bound").0).to_lowercase(),
            what => format!("{what:?}").to_lowercase(),
        };
        self.ways.insert(format!(
            "{word} flags {:x} priority {:x} options {:x}",
            entry.flags, entry.priority, entry.options
        ));
        let slot = match flight.what {
            What::Write | What::Read => 0,
            _ => slot,
        };
        let size = match flight.what {
            What::Write | What::Read => {
                format!(":{} at {}", entry.length, entry.offset)
            }
            What::Pick | What::Recv if entry.priority & FIRST != 0 => {
                format!(":{} first", entry.left())
            }
            What::Pick | What::Recv => format!(":{}", entry.left()),
            What::Send | What::Now => format!(":{}", flight.read(usize::MAX).expect("bytes").len()),
            What::Set => format!(":{}", bound.expect("a bound").1),
            _ => String::new(),
        };
        if let Some((other, slots, same)) = self.asks.last_mut()
            && (&*other, &*same, *slots.end() + 1) == (&word, &size, slot)
        {
            *slots = *slots.start()..=slot;
        } else {
            self.asks.push((word, slot..=slot, size));
        }
    }

    pub(super) fn enter(&mut self, back: u32, until: ring::raw::Until) {
        let mut line = String::new();
        for (word, slots, size) in mem::take(&mut self.asks) {
            let slots = match slots.into_inner() {
                (first, last) if first == last => first.to_string(),
                (first, last) => format!("{first}..={last}"),
            };
            line += &format!("{word} {slots}{size}, ");
        }
        if back != 0 {
            line += &format!("back {back}, ");
        }
        line += &match until {
            ring::raw::Until::Taken => "take".into(),
            ring::raw::Until::Commit => "go".into(),
            ring::raw::Until::Event => "sleep".into(),
            ring::raw::Until::At(at) => {
                use crate::Clock;
                const START: u64 = Clock::tick(0).ns();
                format!(
                    "sleep until {}",
                    at.nanos().saturating_sub(START) / 1_000_000
                )
            }
        };
        self.text.push(line);
    }

    pub(super) fn take(&mut self) -> Vec<String> {
        mem::take(&mut self.text)
    }

    pub(super) fn ways(&self) -> Vec<String> {
        self.ways.iter().cloned().collect()
    }
}
