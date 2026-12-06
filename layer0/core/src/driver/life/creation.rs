use crate::{driver::life::domain, executor};

#[derive(Debug)]
pub enum Cause<'a, E> {
    Create(executor::Kind<'a>),
    Domain(domain::Cause<E>),
}
