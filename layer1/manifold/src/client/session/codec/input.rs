use o3::buffer;

use crate::client::session::{
    codec::{Exact, Progress, Step, staging},
    response,
};

impl<T> Step<T> {
    pub fn item<R, const MAX: u32>(
        input: buffer::Input<&mut R, buffer::Prefix<MAX>>,
        value: T,
    ) -> Self
    where
        R: buffer::Cursor + buffer::raw::Consume,
        T: response::Outcome,
    {
        match value.disposition() {
            response::Direct::RetryInput => {
                drop(value);
                drop(input);
                Self(Progress::RetryInput)
            }
            response::Direct::Committed => {
                input.commit();
                Self(Progress::Item(value))
            }
        }
    }

    pub fn more<R, const MAX: u32>(
        input: buffer::Input<&mut R, buffer::Prefix<MAX>>,
        limit: staging::Limit,
    ) -> Self
    where
        R: buffer::Cursor + buffer::raw::Consume,
    {
        let left = input.left();
        match limit.0 {
            staging::Bound::Buffered(limit) if left >= limit.get() as usize =>
                return Self(Progress::CapacityExhausted),
            staging::Bound::Direct if left != 0 =>
                return Self(Progress::CapacityExhausted),
            staging::Bound::Buffered(_) | staging::Bound::Direct => {}
        }
        input.commit();
        Self(Progress::More { advanced: true, target: None })
    }

    pub fn wait<R: buffer::Cursor>(
        source: &R,
        limit: staging::Limit,
        target: Option<usize>,
    ) -> Self {
        let left = source.as_ref().len();
        let target = match target {
            Some(target) => {
                let staging::Bound::Buffered(limit) = limit.0 else {
                    return Self(Progress::CapacityExhausted);
                };
                if target <= left || target > limit.get() as usize {
                    return Self(Progress::CapacityExhausted);
                }
                Some(Exact::from_valid(target))
            }
            None => {
                match limit.0 {
                    staging::Bound::Buffered(limit) if left >= limit.get() as usize =>
                        return Self(Progress::CapacityExhausted),
                    staging::Bound::Direct if left != 0 =>
                        return Self(Progress::CapacityExhausted),
                    staging::Bound::Buffered(_) | staging::Bound::Direct => {}
                }
                None
            }
        };
        Self(Progress::More { advanced: false, target })
    }

    pub fn wait_eof<R: buffer::Cursor>(source: &R, limit: staging::Limit) -> Self {
        if let staging::Bound::Buffered(retained) = limit.0
            && source.as_ref().len() == retained.get() as usize
        {
            Self(Progress::AwaitEof { retained: Exact(retained) })
        } else {
            Self::wait(source, limit, None)
        }
    }
}
