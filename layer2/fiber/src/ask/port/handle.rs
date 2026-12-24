use crate::{
    ask::{self, flow, hold},
    sealed::id,
};
use dope_manifold::desk;
use std::marker;

pub struct Handle<U> {
    pub(crate) at: u32,
    pub(crate) port: id::Id,
    pool: marker::PhantomData<*mut U>,
}

impl<U> Copy for Handle<U> {}

impl<U> Clone for Handle<U> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<U> Handle<U> {
    pub(crate) const fn new(at: u32, port: id::Id) -> Self {
        Self {
            at,
            port,
            pool: marker::PhantomData,
        }
    }
}

impl<U: desk::Pool> Handle<U> {
    /// the pool's own state
    pub fn own<'a>(self, turn: &'a mut crate::Turn<'_>) -> Option<&'a U::Own>
    where
        U: 'a,
    {
        ask::Here::new(turn, self).map(|near| &near.desk.own)
    }

    /// keeps `count` connections of a group open
    pub fn stand(self, turn: &mut crate::Turn<'_>, group: usize, count: u32) {
        if let Some(near) = ask::Here::new(turn, self)
            && let Some(group) = near.desk.group(group)
        {
            group.hold(near.desk, count);
        }
    }
}

impl<U: desk::Pool<Query: Clone>> Handle<U> {
    pub fn ask<S: ask::Shape<U>>(
        self,
        query: U::Query,
        shape: S,
    ) -> ask::Asked<ask::Ask<U, S, ask::Any>> {
        ask::Ask::new(self, query, shape, ask::Any).into()
    }

    /// a question to one group
    pub fn at<S: ask::Shape<U>>(
        self,
        group: usize,
        query: U::Query,
        shape: S,
    ) -> impl crate::Op<Output = Result<S::Owned, S::Error>> {
        use crate::ask::At;
        let asked = ask::Ask::new(self, query, shape, At(group));
        ask::Asked::from(asked).into_owned()
    }

    /// a question that keeps its connection for more
    pub fn hold<S: ask::Shape<U>>(
        self,
        query: U::Query,
        pin: U::Pin,
        shape: S,
    ) -> hold::Keep<U, S> {
        hold::Keep(ask::Ask::new(self, query, shape, hold::Start(pin)))
    }

    /// a question with an answer in pieces
    pub fn flow<P: flow::Piece<U>>(self, query: U::Query, piece: P) -> flow::Flow<U, P, ask::Any> {
        flow::Flow::new(self, query, piece, ask::Any)
    }

    /// the same on a connection of its own
    pub fn stream<P: flow::Piece<U>>(
        self,
        query: U::Query,
        pin: U::Pin,
        piece: P,
    ) -> flow::Flow<U, P, hold::Start<U::Pin>> {
        flow::Flow::new(self, query, piece, hold::Start(pin))
    }
}
