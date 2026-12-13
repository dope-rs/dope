use std::cell::Cell;

pub struct Owner<'a> {
    pub drops: &'a mut Option<usize>,
    pub value: u64,
}

impl Drop for Owner<'_> {
    fn drop(&mut self) {
        *self.drops = self.drops.and_then(|drops| drops.checked_add(1));
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Rejected(pub u64);

pub enum Probe<'a> {
    Single(&'a Cell<u64>),
    Ordered(&'a Cell<u64>),
    Failing(&'a Cell<u64>),
}

type Source<'a> = (Owner<'a>, Probe<'a>);
type Item<'a> = (&'a mut Option<usize>, u64);

impl<'a> TryFrom<(&Source<'a>, Item<'a>)> for Owner<'a> {
    type Error = Rejected;

    fn try_from(
        ((owner, probe), (drops, value)): (&Source<'a>, Item<'a>),
    ) -> Result<Self, Rejected> {
        match probe {
            Probe::Single(copies) => {
                copies.set(copies.get() + 1);
                return Err(Rejected(1));
            }
            Probe::Ordered(copies) => {
                copies.set(copies.get() + 1);
                assert_eq!(value, copies.get());
            }
            Probe::Failing(_) if value == 2 => return Err(Rejected(owner.value + value)),
            Probe::Failing(_) => {}
        }
        Ok(Self {
            drops,
            value: owner.value + value,
        })
    }
}

impl<'a> From<(Source<'a>, Item<'a>)> for Owner<'a> {
    fn from(((mut owner, probe), (_, value)): (Source<'a>, Item<'a>)) -> Self {
        owner.value += value;
        match probe {
            Probe::Single(_) => assert_eq!(owner.value, 42),
            Probe::Ordered(copies) => {
                assert_eq!(copies.get(), 2);
                assert_eq!(value, 3);
            }
            Probe::Failing(finished) => finished.set(finished.get() + 1),
        }
        owner
    }
}
