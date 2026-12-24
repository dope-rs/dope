use crate::sealed::pile;
use dope::{queue, timer, wake};
use dope_manifold::worker;
use dope_sys::ring;
use o3::data::line;
use std::{cell, marker, pin, task};

thread_local! {
    static CALLED: pile::Pile<wake::At> = const { pile::Pile::new() };
}

fn call(at: wake::At) {
    CALLED.with(|called| called.push(at));
}

#[derive(Default)]
pub struct Waker(cell::Cell<Option<wake::At>>);

impl Waker {
    pub const fn new() -> Self {
        Self(cell::Cell::new(None))
    }

    pub fn register(&self, wake: wake::Wake<'_>) {
        self.0.set(Some(wake.at));
    }

    pub fn wake(&self) {
        if let Some(at) = self.0.take() {
            call(at);
        }
    }
}

#[derive(Clone, Copy)]
enum Call {
    None,
    One,
    All,
}

struct Row {
    place: wake::At,
    call: Call,
}

struct List {
    permit: bool,
    calls: u32,
    line: line::Line<Row, 0>,
    free: line::Stack<Row, 0>,
    rows: line::Rows<Row, 1>,
}

impl List {
    fn join(&mut self, place: wake::At) -> line::Key<Row> {
        let Ok(room) = self.free.room(&mut self.rows) else {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("no number for one more that waits"))
        };
        let at = room.push(Row {
            place,
            call: Call::None,
        });
        self.line.push_back(&mut self.rows, at);
        at
    }

    fn call(&mut self, how: Call) -> Option<line::Key<Row>> {
        let (at, row) = self.line.pop_front(&mut self.rows)?;
        row.call = how;
        call(row.place);
        Some(at)
    }

    fn one(&mut self) {
        if self.call(Call::One).is_none() {
            self.permit = true;
        }
    }
}

pub struct Notify(cell::RefCell<List>);

impl Notify {
    pub const fn new() -> Self {
        Self(cell::RefCell::new(List {
            permit: false,
            calls: 0,
            line: line::Line::BLANK,
            free: line::Stack::BLANK,
            rows: line::Rows::BLANK,
        }))
    }

    pub fn notified(&self) -> Notified<'_> {
        Notified {
            to: self,
            calls: self.0.borrow().calls,
            at: None,
        }
    }

    pub fn notify_one(&self) {
        self.0.borrow_mut().one();
    }

    pub fn notify_waiters(&self) {
        let mut list = self.0.borrow_mut();
        list.calls = list.calls.wrapping_add(1);
        while list.call(Call::All).is_some() {}
    }
}

impl Default for Notify {
    fn default() -> Self {
        Self::new()
    }
}

#[must_use = "an operation does nothing unless it is awaited"]
pub struct Notified<'a> {
    to: &'a Notify,
    calls: u32,
    at: Option<line::Key<Row>>,
}

impl crate::Op for Notified<'_> {
    type Output = ();

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<()> {
        use std::mem::take;
        let this = self.get_mut();
        let list = &mut *this.to.0.borrow_mut();
        let place = turn.wake().at;
        if let Some(at) = this.at {
            let row = &mut list.rows[at];
            if let Call::None = row.call {
                row.place = place;
                return task::Poll::Pending;
            }
            list.free.push(&mut list.rows, at);
            this.at = None;
        } else if !take(&mut list.permit) && list.calls == this.calls {
            this.at = Some(list.join(place));
            return task::Poll::Pending;
        }
        task::Poll::Ready(())
    }
}

impl Drop for Notified<'_> {
    fn drop(&mut self) {
        let Some(at) = self.at else {
            return;
        };
        let list = &mut *self.to.0.borrow_mut();
        match list.rows[at].call {
            Call::None => {
                list.free.take(&mut list.line, &mut list.rows, at);
            }
            Call::One => {
                list.free.push(&mut list.rows, at);
                list.one();
            }
            Call::All => {
                list.free.push(&mut list.rows, at);
            }
        }
    }
}

pub struct Keeper<H>(marker::PhantomData<H>);

impl<H> Keeper<H> {
    /// starts with an empty list
    pub fn new(_: &crate::Gate<'_>) -> Self {
        CALLED.with(pile::Pile::clear);
        Self(marker::PhantomData)
    }
}

impl<H> worker::Wide for Keeper<H> {
    type Own = Self;
    const WIDTH: u8 = 0;
    const BELLS: wake::Size = wake::Size::NONE;
    const NEED: u32 = 0;
    const MORE: u32 = 0;
}

impl<'d, H, N: worker::Nat> worker::Kinds<'d, N> for Keeper<H> {
    type Host = H;

    fn wake<K: ring::raw::Kernel>(
        &mut self,
        _: timer::Tick,
        _: &mut H,
        _: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        CALLED.with(|called| {
            if !called.is_empty() {
                for &at in called.all.borrow().iter() {
                    bell.wake(at).wake();
                }
                called.clear();
            }
        });
    }

    fn rest(&mut self, _: timer::Tick, _: &mut H) -> timer::Due {
        if CALLED.with(pile::Pile::is_empty) {
            timer::Due::NONE
        } else {
            timer::Due::PAST
        }
    }
}
