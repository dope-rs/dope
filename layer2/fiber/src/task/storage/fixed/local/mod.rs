use std::pin;

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Removal {
    Removed,
    Absent,
}

pub trait Member {
    type Fiber;

    fn value(&mut self) -> pin::Pin<&mut Self::Fiber>;
    fn discard(self);
}

pub struct Entry<M, I> {
    pub(in crate::task::storage::fixed) member: M,
    pub(in crate::task::storage::fixed) id: I,
}

impl<M: Member, I> Entry<M, I> {
    pub fn get(&mut self) -> &M::Fiber {
        self.member.value().into_ref().get_ref()
    }

    pub fn into_id(self) -> I {
        self.id
    }

    pub fn remove(self) {
        self.member.discard();
    }
}
