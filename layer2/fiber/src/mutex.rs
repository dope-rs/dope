use crate::{
    ask,
    sealed::{gate, id, number},
};
use dope::{queue, timer, wake};
use dope_manifold::worker;
use dope_sys::ring;
use o3::claim;
use std::{cell, collections, marker, ops, pin, rc, task};

pub struct Handle<T> {
    at: u32,
    port: id::Id,
    value: marker::PhantomData<*mut T>,
}

impl<T> Copy for Handle<T> {}

impl<T> Clone for Handle<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Handle<T> {
    pub fn lock(self) -> Lock<T> {
        Lock {
            to: self,
            ticket: None,
        }
    }
}

#[must_use = "an operation does nothing unless it is awaited"]
pub struct Lock<T> {
    to: Handle<T>,
    ticket: Option<(number::Number, usize)>,
}

struct Home<T>(rc::Rc<cell::Cell<Option<T>>>);

impl<T> claim::Annul<T> for Home<T> {
    fn annul(self, live: T) {
        self.0.set(Some(live));
    }
}

pub struct Guard<T>(claim::Bond<T, Home<T>>);

impl<T> ops::Deref for Guard<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> ops::DerefMut for Guard<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

enum Head {
    Idle,
    Waiting,
    Called(number::Number),
}

struct Line<'d> {
    head: Head,
    base: usize,
    turns: collections::VecDeque<(number::Number, wake::Wake<'d>)>,
}

pub struct Port<'d, T> {
    pub(crate) id: id::Id,
    home: rc::Rc<cell::Cell<Option<T>>>,
    line: gate::Shared<'d, Line<'d>>,
}

impl<'d, T> Port<'d, T> {
    pub fn new(gate: &crate::Gate<'d>, value: T) -> Self {
        Self {
            id: id::Id::next(),
            home: rc::Rc::new(cell::Cell::new(Some(value))),
            line: gate.bind(Line {
                head: Head::Idle,
                base: 0,
                turns: collections::VecDeque::new(),
            }),
        }
    }

    pub fn handle(&self, at: u32) -> Handle<T> {
        Handle {
            at,
            port: self.id,
            value: marker::PhantomData,
        }
    }

    fn ready<'x>(&'x self, gate: &'x mut crate::Gate<'d>) -> Option<&'x mut Line<'d>> {
        let line = gate.edit(&self.line);
        match line.head {
            Head::Idle => None,
            Head::Waiting if rc::Rc::strong_count(&self.home) != 1 => None,
            _ => Some(line),
        }
    }
}

impl<T> crate::Op for Lock<T> {
    type Output = Result<Guard<T>, ask::Full>;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        let this = self.get_mut();
        let port = turn.asks.single::<Port<T>>(this.to.at, this.to.port);
        let port = port.ok_or(ask::Full(0))?;
        let (line, wake) = port.line.reach(turn.key, turn.wake);
        let first = match line.head {
            Head::Idle => true,
            Head::Called(id) if matches!(this.ticket, Some((own, _)) if own == id) => {
                line.head = if line.turns.is_empty() {
                    Head::Idle
                } else {
                    Head::Waiting
                };
                true
            }
            _ => false,
        };
        if first && let Some(value) = port.home.take() {
            let home = Home(port.home.clone());
            return task::Poll::Ready(Ok(Guard(claim::Bond::arm(value, home))));
        }
        if let Some((id, at)) = this.ticket
            && let Some((its, old)) = line.turns.get_mut(at.wrapping_sub(line.base))
            && *its == id
        {
            *old = wake;
            return task::Poll::Pending;
        }
        let id = number::Number::next();
        this.ticket = Some((id, line.base.wrapping_add(line.turns.len())));
        line.turns.push_back((id, wake));
        if let Head::Idle = line.head {
            line.head = Head::Waiting;
        }
        task::Poll::Pending
    }
}

/// the place of a lock among those of a fiber
pub struct Place<'d, T, I>(marker::PhantomData<(&'d Port<'d, T>, I)>);

impl<T, I> Default for Place<'_, T, I> {
    fn default() -> Self {
        Self(marker::PhantomData)
    }
}

pub struct Keeper<'d, T, H, I>(marker::PhantomData<(&'d Port<'d, T>, H, I)>);

impl<T, H, I> Keeper<'_, T, H, I> {
    pub const NEW: Self = Self(marker::PhantomData);
}

impl<T, H, I> worker::Wide for Keeper<'_, T, H, I> {
    type Own = Self;
    const WIDTH: u8 = 0;
    const BELLS: wake::Size = wake::Size::NONE;
    const NEED: u32 = 0;
    const MORE: u32 = 0;
}

impl<'d, T, H, I, N> worker::Kinds<'d, N> for Keeper<'d, T, H, I>
where
    T: 'd,
    H: ask::Ports<'d, Port<'d, T>, I> + crate::Gated<'d>,
    N: worker::Nat,
{
    type Host = H;

    fn wake<K: ring::raw::Kernel>(
        &mut self,
        _: timer::Tick,
        host: &mut H,
        _: &mut queue::Ring<'d, K>,
        _: &'d wake::Bell,
    ) {
        if let Some(line) = host.port().ready(host.gate()) {
            line.head = match line.turns.pop_front() {
                Some((id, wake)) => {
                    line.base = line.base.wrapping_add(1);
                    wake.wake();
                    Head::Called(id)
                }
                None => Head::Idle,
            };
        }
    }

    fn rest(&mut self, _: timer::Tick, host: &mut H) -> timer::Due {
        if host.port().ready(host.gate()).is_some() {
            timer::Due::PAST
        } else {
            timer::Due::NONE
        }
    }
}
