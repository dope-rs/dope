use crate::{ask, sealed::id};
use dope::{queue, timer, wake};
use dope_manifold::worker;
use dope_sys::ring;
use o3::{claim, data::line};
use std::{cell, marker, ops, pin, rc, task};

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
    ticket: Option<(rc::Rc<cell::RefCell<List>>, line::Key<Row>)>,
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
    /// has one pass to take the value
    Called(line::Key<Row>),
}

struct Row(wake::At);

struct List {
    head: Head,
    line: line::Line<Row, 0>,
    free: line::Stack<Row, 0>,
    rows: line::Rows<Row, 1>,
}

impl List {
    fn join(&mut self, place: wake::At) -> line::Key<Row> {
        let Ok(room) = self.free.room(&mut self.rows) else {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("no number for one more lock"))
        };
        let at = room.push(Row(place));
        self.stand(at);
        at
    }

    fn stand(&mut self, at: line::Key<Row>) {
        self.line.push_back(&mut self.rows, at);
        if let Head::Idle = self.head {
            self.head = Head::Waiting;
        }
    }

    fn is_called(&self, at: line::Key<Row>) -> bool {
        matches!(self.head, Head::Called(called) if called == at)
    }

    fn leave(&mut self, at: line::Key<Row>) {
        if self.rows.linked::<0>(at).is_some() {
            self.free.take(&mut self.line, &mut self.rows, at);
        } else {
            self.free.push(&mut self.rows, at);
        }
        if self.is_called(at) {
            self.head = Head::Waiting;
        }
        if matches!(self.head, Head::Waiting) && self.line.is_empty() {
            self.head = Head::Idle;
        }
    }
}

pub struct Port<'d, T> {
    pub(crate) id: id::Id,
    home: rc::Rc<cell::Cell<Option<T>>>,
    list: rc::Rc<cell::RefCell<List>>,
    life: marker::PhantomData<*mut &'d ()>,
}

impl<'d, T> Port<'d, T> {
    pub fn new(_: &crate::Gate<'d>, value: T) -> Self {
        Self {
            id: id::Id::next(),
            home: rc::Rc::new(cell::Cell::new(Some(value))),
            list: rc::Rc::new(cell::RefCell::new(List {
                head: Head::Idle,
                line: line::Line::BLANK,
                free: line::Stack::BLANK,
                rows: line::Rows::BLANK,
            })),
            life: marker::PhantomData,
        }
    }

    pub fn handle(&self, at: u32) -> Handle<T> {
        Handle {
            at,
            port: self.id,
            value: marker::PhantomData,
        }
    }

    fn is_ready(&self) -> bool {
        match self.list.borrow().head {
            Head::Idle => false,
            Head::Waiting => rc::Rc::strong_count(&self.home) == 1,
            Head::Called(_) => true,
        }
    }
}

impl<T> crate::Op for Lock<T> {
    type Output = Result<Guard<T>, ask::Full>;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        let this = self.get_mut();
        let port = turn.asks.single::<Port<T>>(this.to.at, this.to.port);
        let port = port.ok_or(ask::Full(0))?;
        let list = &mut *port.list.borrow_mut();
        let own = this.ticket.as_ref().map(|ticket| ticket.1);
        let first = match list.head {
            Head::Idle => true,
            Head::Waiting => false,
            Head::Called(at) => own == Some(at),
        };
        if first && let Some(value) = port.home.take() {
            if let Some(at) = own {
                list.leave(at);
                this.ticket = None;
            }
            let home = Home(port.home.clone());
            return task::Poll::Ready(Ok(Guard(claim::Bond::arm(value, home))));
        }
        let place = turn.wake().at;
        match own {
            Some(at) => {
                list.rows[at].0 = place;
                if !list.is_called(at) && list.rows.linked::<0>(at).is_none() {
                    list.stand(at);
                }
            }
            None => this.ticket = Some((port.list.clone(), list.join(place))),
        }
        task::Poll::Pending
    }
}

impl<T> Drop for Lock<T> {
    fn drop(&mut self) {
        if let Some((list, at)) = self.ticket.take() {
            list.borrow_mut().leave(at);
        }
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
    H: ask::Ports<'d, Port<'d, T>, I>,
    N: worker::Nat,
{
    type Host = H;

    fn wake<K: ring::raw::Kernel>(
        &mut self,
        _: timer::Tick,
        host: &mut H,
        _: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        let port = host.port();
        if !port.is_ready() {
            return;
        }
        let list = &mut *port.list.borrow_mut();
        list.head = match list.line.pop_front(&mut list.rows) {
            Some((at, row)) => {
                bell.wake(row.0).wake();
                Head::Called(at)
            }
            None => Head::Idle,
        };
    }

    fn rest(&mut self, _: timer::Tick, host: &mut H) -> timer::Due {
        if host.port().is_ready() {
            timer::Due::PAST
        } else {
            timer::Due::NONE
        }
    }
}
