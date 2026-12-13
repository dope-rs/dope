use std::convert::Infallible;

use crate::common::macros::fairness::{Child, Record};
use engine::core::executor;

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
pub struct Branch<A, B> {
    #[pin]
    #[app]
    pub first: A,
    #[pin]
    #[app]
    pub second: B,
}

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
pub struct Absent<T> {
    #[pin]
    #[app]
    pub first: T,
    #[pin]
    #[app(optional)]
    pub second: Option<T>,
}

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
pub struct Owned<T, G> {
    #[pin]
    #[app]
    pub app: T,
    #[dispatcher(state)]
    pub guard: G,
}

pub struct Unselected;

impl executor::Observer<'_> for Unselected {
    type Scope = Infallible;
    const COORDS: usize = 1;
}

type Level<T> = Branch<T, T>;
type Four<T> = Level<Level<T>>;
#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
pub struct Tree<'d> {
    #[pin]
    #[app]
    root: Level<Four<Four<Four<Child<'d, false>>>>>,
}

impl<'d> Tree<'d> {
    pub fn new(mut records: impl Iterator<Item = Record<'d>>) -> Self {
        let mut leaf = || {
            let Some(record) = records.next() else {
                unreachable!("leaves")
            };
            Child { record }
        };
        Self {
            root: pair(|| four(|| four(|| four(&mut leaf)))),
        }
    }
}

fn pair<T>(mut make: impl FnMut() -> T) -> Level<T> {
    Branch {
        first: make(),
        second: make(),
    }
}

fn four<T>(mut make: impl FnMut() -> T) -> Four<T> {
    pair(|| pair(&mut make))
}
