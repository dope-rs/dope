use crate::{ask, sealed::number};
use dope_manifold::desk;

pub(crate) mod any;

pub trait Pick<U: desk::Pool> {
    type Held;

    fn on(&self) -> Option<(u32, number::Number)> {
        None
    }

    fn at(&self) -> Option<usize> {
        None
    }

    fn pin(&self) -> Option<U::Pin> {
        None
    }

    fn hold(to: ask::Handle<U>, place: u32, owner: &mut ask::Owner) -> Self::Held;
}

pub(crate) struct At(pub(crate) usize);

impl<U: desk::Pool> Pick<U> for At {
    type Held = ();

    fn at(&self) -> Option<usize> {
        Some(self.0)
    }

    fn hold(_: ask::Handle<U>, _: u32, _: &mut ask::Owner) {}
}

pub(crate) struct Live<U: desk::Pool, A: Pick<U>>(pub(crate) ask::Seat<U>, pub(crate) A::Held);

type Free<'x, 'd, U> = (u32, desk::Idle<'x, 'd, U>, &'x mut ask::Owner);

fn free<'x, 'd: 'x, U: desk::Pool + 'x>(
    places: impl IntoIterator<Item = (u32, &'x mut ask::Place<'d, U>)>,
    pool: &desk::Desk<'d, U>,
) -> Option<Free<'x, 'd, U>> {
    places.into_iter().find_map(|(at, place)| {
        let (wait, plain) = place;
        if plain.0.holds.is_some() {
            return None;
        }
        match wait.look(pool) {
            desk::Look::Idle(idle) => Some((at, idle, &mut plain.0)),
            _ => None,
        }
    })
}

fn held<'x, 'd: 'x, U: desk::Pool, E: From<U::Fault> + From<ask::Full>>(
    places: &'x mut [ask::Place<'d, U>],
    (at, number): (u32, number::Number),
    pool: &desk::Desk<'d, U>,
) -> Result<Free<'x, 'd, U>, E> {
    use dope_manifold::desk::Miss;
    let lost = || U::Fault::from(Miss::Lost);
    let count = places.len();
    let (left, rest) = places.split_at_mut_checked(at as usize).ok_or_else(lost)?;
    let ((wait, plain), right) = rest
        .split_first_mut()
        .filter(|(place, _right)| place.1.0.holds == Some(number))
        .ok_or_else(lost)?;
    if plain.0.asks.is_some() {
        let others = (0..).zip(left).chain((at + 1..).zip(right));
        let (at, idle, owner) = free(others, pool).ok_or(ask::Full(count))?;
        return Ok((at, idle.on(wait), owner));
    }
    match wait.look(pool) {
        desk::Look::Idle(idle) if idle.kept.is_some() => Ok((at, idle, &mut plain.0)),
        desk::Look::Done(answer, busy) => {
            let fault = answer.as_ref().err().copied();
            busy.end();
            Err(fault.unwrap_or_else(lost).into())
        }
        _ => Err(lost().into()),
    }
}

impl<U: desk::Pool<Query: Clone>, A: Pick<U>> Live<U, A> {
    pub(crate) fn open<S, P, E>(
        (to, is_kept): (ask::Handle<U>, bool),
        turn: &mut crate::Turn<'_>,
        query: &U::Query,
        pick: &A,
        shape: &S,
    ) -> Result<(Self, P::Rest), E>
    where
        P: ask::Up<U, S, E>,
        E: From<U::Fault> + From<ask::Full>,
    {
        use crate::ask::{Here, seat::is_left};
        let near = Here::new(turn, to).ok_or(ask::Full(0))?;
        if is_left() {
            use crate::ask::seat::clear;
            clear(near.places, near.desk);
        }
        let (place, mut idle, owner) = if let Some(on) = pick.on() {
            held::<U, E>(near.places, on, near.desk)?
        } else {
            let count = near.places.len();
            let places = (0..).zip(&mut *near.places);
            free(places, near.desk).ok_or(ask::Full(count))?
        };
        if let Some(at) = pick.at() {
            idle = idle.at(near.desk.group(at).ok_or(ask::Full(0))?);
        }
        if let Some(pin) = pick.pin() {
            idle = idle.keep(pin);
        }
        let mut rest = P::ask(shape, near.desk, idle, near.wake, query.clone())?;
        let seat = ask::Seat::new(to, place, &mut owner.asks, is_kept);
        let live = Self(seat, A::hold(to, place, owner));
        if !P::is_all(&rest)
            && let Some((wait, _)) = near.places.get(place as usize)
        {
            P::more(shape, &mut rest, near.desk, wait, near.wake)?;
        }
        Ok((live, rest))
    }
}
