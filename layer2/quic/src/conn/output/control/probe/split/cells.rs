use o3::{
    alloc::Global,
    depot::{array::copy, capacity},
};

#[repr(u32)]
pub(super) enum Cells<T: Copy> {
    Inline(capacity::Count, copy::Vec<T, 2>),
    Heap(capacity::Count, Vec<T>),
}

impl<T: Copy> Cells<T> {
    pub(super) const fn new() -> Self {
        Self::Inline(capacity::Count::EMPTY, copy::Vec::new())
    }

    pub(super) fn parts(&self) -> (capacity::Count, &[T]) {
        match self {
            Self::Inline(ready, values) => (*ready, values),
            Self::Heap(ready, values) => (*ready, values),
        }
    }

    pub(super) fn parts_mut(&mut self) -> (&mut capacity::Count, &mut [T]) {
        match self {
            Self::Inline(ready, values) => (ready, values),
            Self::Heap(ready, values) => (ready, values),
        }
    }

    pub(super) fn try_spill<const MAX: usize>(
        &self,
        request: usize,
    ) -> Result<Option<Vec<T>>, capacity::Reason> {
        let len = self.parts().1.len();
        if request > MAX - len {
            return Err(capacity::Reason::Full);
        }
        if len + request <= 2 || matches!(self, Self::Heap(..)) {
            Ok(None)
        } else {
            Global
                .try_vec(MAX)
                .map(Some)
                .map_err(capacity::Reason::Allocation)
        }
    }

    pub(super) fn append<U: Copy>(&mut self, spill: Option<Vec<T>>, entries: &[U])
    where
        T: From<U>,
    {
        let rows = entries.iter().copied().map(T::from);
        match self {
            Self::Heap(_, values) => values.extend(rows),
            Self::Inline(ready, values) => {
                if let Some(mut block) = spill {
                    block.extend_from_slice(values);
                    block.extend(rows);
                    *self = Self::Heap(*ready, block);
                } else {
                    for row in rows {
                        let Some(slot) = values.vacancy() else {
                            unreachable!("inline")
                        };
                        slot.insert(row);
                    }
                }
            }
        }
    }

    pub(super) fn remove<const READY: bool>(&mut self, index: usize) -> usize {
        let (ready, values) = self.parts_mut();
        let hole = if READY || index < ready.get() {
            *ready = capacity::Count::new(ready.raw() - 1);
            let end = ready.get();
            if index != end {
                values[index] = values[end];
            }
            end
        } else {
            index
        };
        let last = values.len() - 1;
        if hole != last {
            values[hole] = values[last];
        }
        match self {
            Self::Inline(_, values) => values.pop(),
            Self::Heap(_, values) => values.pop(),
        };
        hole
    }
}
