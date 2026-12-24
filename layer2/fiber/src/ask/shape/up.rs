use crate::ask;
use dope::wake;
use dope_manifold::desk;

/// a question without bytes of its own
pub enum Bare {}

/// a question that writes its bytes, in pieces if need be
pub enum Noted {}

pub trait Up<U: desk::Pool, S, E> {
    type Rest: Default;

    fn is_all(rest: &Self::Rest) -> bool;
    fn ask<'d>(
        shape: &S,
        desk: &mut desk::Desk<'d, U>,
        idle: desk::Idle<'_, 'd, U>,
        wake: wake::Wake<'d>,
        query: U::Query,
    ) -> Result<Self::Rest, E>;
    fn more<'d>(
        shape: &S,
        rest: &mut Self::Rest,
        desk: &mut desk::Desk<'d, U>,
        wait: &desk::Wait<'d, U>,
        wake: wake::Wake<'d>,
    ) -> Result<(), E>;
}

impl<U: desk::Pool, S, E> Up<U, S, E> for Bare {
    type Rest = ();

    fn is_all((): &()) -> bool {
        true
    }

    fn ask<'d>(
        _: &S,
        desk: &mut desk::Desk<'d, U>,
        idle: desk::Idle<'_, 'd, U>,
        wake: wake::Wake<'d>,
        query: U::Query,
    ) -> Result<(), E> {
        idle.ask(desk, wake, query);
        Ok(())
    }

    fn more<'d>(
        _: &S,
        (): &mut (),
        _: &mut desk::Desk<'d, U>,
        _: &desk::Wait<'d, U>,
        _: wake::Wake<'d>,
    ) -> Result<(), E> {
        Ok(())
    }
}

impl<U: desk::Pool, S: ask::Note<E>, E> Up<U, S, E> for Noted {
    type Rest = Option<usize>;

    fn is_all(rest: &Option<usize>) -> bool {
        rest.is_none()
    }

    fn ask<'d>(
        shape: &S,
        desk: &mut desk::Desk<'d, U>,
        idle: desk::Idle<'_, 'd, U>,
        wake: wake::Wake<'d>,
        query: U::Query,
    ) -> Result<Option<usize>, E> {
        let mut note = idle.note(desk);
        let rest = shape.note(0, &mut note.space())?;
        if rest.is_some() {
            note = note.more();
        }
        note.ask(wake, query);
        Ok(rest)
    }

    fn more<'d>(
        shape: &S,
        rest: &mut Option<usize>,
        desk: &mut desk::Desk<'d, U>,
        wait: &desk::Wait<'d, U>,
        wake: wake::Wake<'d>,
    ) -> Result<(), E> {
        if let Some(from) = *rest
            && let Some(mut sheet) = wait.feed(desk, wake)
        {
            *rest = shape.note(from, &mut sheet)?;
            if rest.is_none() {
                wait.fin(desk);
            }
        }
        Ok(())
    }
}
