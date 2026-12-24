use crate::path;
use std::{
    collections::{self, vec_deque},
    ops,
};

/// unacknowledged packets and loss detection (RFC 9002, 6.1)
#[derive(Debug)]
pub(crate) struct Flight<T> {
    sent: collections::VecDeque<path::Sent<T>>,
    top: u64,
}

enum Take<'a, T> {
    Front(&'a mut collections::VecDeque<path::Sent<T>>, u64),
    Middle(vec_deque::Drain<'a, path::Sent<T>>),
}

impl<T> Iterator for Take<'_, T> {
    type Item = path::Sent<T>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Front(sent, end) => {
                let next = sent.pop_front_if(|first| first.number < *end);
                if next.is_none()
                    && let Some(first) = sent.front_mut()
                {
                    first.fresh = true;
                }
                next
            }
            Self::Middle(sent) => sent.next(),
        }
    }
}

impl<T> Flight<T> {
    pub(crate) const NEW: Self = Self {
        sent: collections::VecDeque::new(),
        top: 0,
    };

    pub(crate) fn push(&mut self, number: u64, at: u64, size: u16, item: T) {
        self.sent.push_back(path::Sent {
            number,
            at,
            size,
            fresh: self.sent.is_empty(),
            item,
        });
    }

    pub(crate) fn take(&mut self, numbers: ops::Range<u64>) -> impl Iterator<Item = path::Sent<T>> {
        self.top = self.top.max(numbers.end);
        match self.sent.front() {
            Some(first) if first.number < numbers.start => {
                let below = |number| move |sent: &path::Sent<T>| sent.number < number;
                let start = self.sent.partition_point(below(numbers.start));
                let end = self.sent.partition_point(below(numbers.end));
                if let Some(next) = self.sent.get_mut(end) {
                    next.fresh = true;
                }
                Take::Middle(self.sent.drain(start..end))
            }
            _ => Take::Front(&mut self.sent, numbers.end),
        }
    }

    pub(crate) fn remove(&mut self, number: u64) -> Option<path::Sent<T>> {
        let at = self.sent.binary_search_by_key(&number, |sent| sent.number);
        let at = at.ok()?;
        let sent = self.sent.remove(at)?;
        if sent.fresh
            && let Some(next) = self.sent.get_mut(at)
        {
            next.fresh = true;
        }
        Some(sent)
    }

    pub(crate) fn lost(&mut self, before: u64) -> impl Iterator<Item = path::Sent<T>> {
        use std::iter::from_fn;
        let top = self.top;
        let is_late = move |first: &mut path::Sent<T>| {
            first.number < top && (top - first.number > 3 || first.at <= before)
        };
        from_fn(move || self.sent.pop_front_if(is_late))
    }

    pub(crate) fn oldest(&self) -> Option<u64> {
        Some(self.sent.front()?.number)
    }

    pub(crate) fn passed(&self) -> Option<u64> {
        let first = self.sent.front()?;
        (first.number < self.top).then_some(first.at)
    }

    pub(crate) fn due(&self, pace: &path::Pace) -> Option<u64> {
        Some(self.passed()? + pace.trip.loss())
    }

    pub(crate) fn last(&self) -> Option<u64> {
        Some(self.sent.back()?.at)
    }

    pub(crate) fn iter_mut(&mut self) -> vec_deque::IterMut<'_, path::Sent<T>> {
        self.sent.iter_mut()
    }

    pub(crate) fn drain(&mut self) -> vec_deque::Drain<'_, path::Sent<T>> {
        self.sent.drain(..)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.sent.is_empty()
    }
}
