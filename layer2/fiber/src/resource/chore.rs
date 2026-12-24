use crate::{
    ask, place,
    sealed::{gate, number},
};
use dope::{timer, wake};
use dope_manifold::{chore, keep, worker};
use dope_sys::ring;
use std::{collections, convert, marker, ops, task};

/// runs a service on a worker that is already built
pub struct Program<W>(marker::PhantomData<W>);

impl<W> Program<W> {
    pub fn run<'d, S, T, K>(
        service: &mut S,
        input: S::Input,
        worker: &mut worker::Worker<'_, 'd, T, K>,
    ) -> Result<S::Output, worker::Stopped>
    where
        S: crate::Service,
        T: worker::Kinds<'d, worker::Zero, Host: crate::Gated<'d> + worker::Host>,
        W: keep::Keep<'d, T::Host> + ask::Asks<'d, T::Host>,
        K: ring::raw::Kernel,
    {
        use dope_manifold::chore::Chores;
        use std::pin;
        let fiber = number::Number::next();
        let main = Main::<T::Host, W, _> {
            body: pin::pin!(Some(service.serve(input, fiber.frame()))),
            fiber,
            table: None,
            host: marker::PhantomData,
        };
        let mut front = Chores::new(main, &mut worker.host);
        worker.drive(&mut front)
    }
}

fn turn<'d, H: crate::Gated<'d>, W: ask::Asks<'d, H>, P, O>(
    table: &mut Option<ask::Table<W>>,
    work: &mut (W, P),
    host: &mut H,
    now: timer::Tick,
    wake: wake::Wake<'d>,
    poll: impl FnOnce(&mut P, &mut crate::Turn<'_>) -> task::Poll<O>,
) -> ops::ControlFlow<O, timer::Due> {
    use crate::Lent;
    use dope_manifold::{
        conn::Ranks,
        io::{Pass, Seen},
        keep::Use,
    };
    let (asks, place) = work;
    let mut used = Use::Live;
    let none;
    let table = if const { W::COUNT == 0 } {
        none = W::table(host);
        &none
    } else {
        table.get_or_insert_with(|| W::table(host))
    };
    let mut end = 0;
    let lent = Lent::alone(&mut end);
    let places = (table, &mut *asks);
    let pass = Pass {
        now,
        bell: wake.bell,
        bells: wake.at.rows(0),
        purse: Ranks::NONE,
    };
    let seen = Seen::from(&pass);
    let mut turn = crate::Turn::new(&seen, lent, host.gate(), places, &mut used);
    let result = poll(place, &mut turn);
    let rest = turn.rest();
    asks.back(host);
    match result {
        task::Poll::Ready(out) => ops::ControlFlow::Break(out),
        task::Poll::Pending => ops::ControlFlow::Continue(rest.due),
    }
}

struct Main<'a, H, W: ask::Places, F> {
    body: std::pin::Pin<&'a mut Option<F>>,
    fiber: number::Number,
    table: Option<ask::Table<W>>,
    host: marker::PhantomData<H>,
}

impl<'d, H, W, F: Future> chore::Chore<'d> for Main<'_, H, W, F>
where
    H: crate::Gated<'d>,
    W: keep::Keep<'d, H> + ask::Asks<'d, H>,
{
    type Host = H;
    type Work = (W, ());
    type Out = F::Output;

    fn turn(
        &mut self,
        work: &mut Self::Work,
        host: &mut H,
        now: timer::Tick,
        wake: wake::Wake<'d>,
    ) -> ops::ControlFlow<Self::Out, timer::Due> {
        turn(&mut self.table, work, host, now, wake, |(), turn| {
            use crate::sealed::held::Held;
            let Some(body) = self.body.as_mut().as_pin_mut() else {
                use crate::sealed::held::over;
                over()
            };
            let out = task::ready!(Held::run(body, self.fiber, turn));
            self.body.set(None);
            task::Poll::Ready(out)
        })
    }
}

/// runs a fiber once every `span`, never two at a time
pub struct Every<'d, H, J: place::Make, R, W: ask::Places, const S: usize> {
    span: timer::Span,
    last: Option<timer::Tick>,
    input: J::Input,
    show: R,
    table: Option<ask::Table<W>>,
    host: marker::PhantomData<(&'d J, H)>,
}

impl<H, J: place::Make, R, W: ask::Places, const S: usize> Every<'_, H, J, R, W, S> {
    pub fn new(span: timer::Span, input: J::Input, show: R) -> Self {
        Self {
            span,
            last: None,
            input,
            show,
            table: None,
            host: marker::PhantomData,
        }
    }
}

impl<'d, H, J, R, W, const S: usize> chore::Chore<'d> for Every<'d, H, J, R, W, S>
where
    H: crate::Gated<'d>,
    J: place::Make<Input: Clone>,
    R: place::Show<J, Out = ()> + Clone,
    W: keep::Keep<'d, H> + ask::Asks<'d, H>,
{
    type Host = H;
    type Work = (W, keep::Still<place::Cell<'d, J, S>>);
    type Out = convert::Infallible;

    fn turn(
        &mut self,
        work: &mut Self::Work,
        host: &mut H,
        now: timer::Tick,
        wake: wake::Wake<'d>,
    ) -> ops::ControlFlow<Self::Out, timer::Due> {
        let span = self.span;
        let first = self.last.is_none();
        let last = self.last.get_or_insert(now);
        let end = last.after(span);
        let result = turn(&mut self.table, work, host, now, wake, |still, turn| {
            let cell = still.pin();
            if !cell.is_blank() {
                return cell.poll(turn, self.show.clone());
            }
            if !first && !end.is_past(now) {
                turn.by(end);
                return task::Poll::Pending;
            }
            cell.first(self.input.clone(), turn, self.show.clone())
        });
        if let ops::ControlFlow::Continue(due) = result {
            return ops::ControlFlow::Continue(due);
        }
        if span == timer::Span::ZERO {
            *last = now;
        } else if end.is_past(now) {
            use std::time::Duration;
            let late = now.since(*last).get();
            *last = *last + Duration::from_millis(late - late % span.get());
        }
        ops::ControlFlow::Continue(last.after(span))
    }
}

struct Queue<'d, I> {
    items: collections::VecDeque<I>,
    most: usize,
    rest: wake::Bell,
    hands: Vec<wake::Wake<'d>>,
}

/// a queue of work, shared by several fibers
pub struct Line<'d, I>(gate::Shared<'d, Queue<'d, I>>);
/// a free place in the queue
pub struct Vacant<'x, 'd, I>(&'x mut Queue<'d, I>);

impl<'d, I> Line<'d, I> {
    pub fn new(gate: &crate::Gate<'d>, most: usize) -> Self {
        use o3::store::layout::Starved;
        Self(gate.bind(Queue {
            items: collections::VecDeque::with_capacity(most),
            most,
            rest: Starved::settle(wake::Bell::new()),
            hands: Vec::new(),
        }))
    }

    pub fn vacant<'x>(&'x self, turn: &'x mut crate::Turn<'_>) -> Option<Vacant<'x, 'd, I>> {
        let (line, ..) = turn.open(&self.0);
        (line.items.len() < line.most).then_some(Vacant(line))
    }
}

impl<I> Vacant<'_, '_, I> {
    pub fn push(self, input: I) {
        self.0.items.push_back(input);
        if let Ok(at) = self.0.rest.next() {
            self.0.hands[at as usize].wake();
        }
    }
}

/// one of the fibers that work on a `Line`
pub struct Hand<'d, H, J: place::Make, R, W: ask::Places, const S: usize> {
    line: &'d Line<'d, J::Input>,
    at: Option<u32>,
    show: R,
    table: Option<ask::Table<W>>,
    host: marker::PhantomData<(&'d J, H)>,
}

impl<'d, H, J: place::Make, R, W: ask::Places, const S: usize> Hand<'d, H, J, R, W, S> {
    pub fn new(line: &'d Line<'d, J::Input>, show: R) -> Self {
        Self {
            line,
            at: None,
            show,
            table: None,
            host: marker::PhantomData,
        }
    }
}

impl<'d, H, J, R, W, const S: usize> chore::Chore<'d> for Hand<'d, H, J, R, W, S>
where
    H: crate::Gated<'d>,
    J: place::Make,
    R: place::Show<J, Out = ()> + Clone,
    W: keep::Keep<'d, H> + ask::Asks<'d, H>,
{
    type Host = H;
    type Work = (W, keep::Still<place::Cell<'d, J, S>>);
    type Out = convert::Infallible;

    fn turn(
        &mut self,
        work: &mut Self::Work,
        host: &mut H,
        now: timer::Tick,
        wake: wake::Wake<'d>,
    ) -> ops::ControlFlow<Self::Out, timer::Due> {
        turn(&mut self.table, work, host, now, wake, |still, turn| {
            let mut cell = still.pin();
            if !cell.is_blank() {
                task::ready!(cell.as_mut().poll(turn, self.show.clone()));
            }
            let (line, ..) = turn.open(&self.line.0);
            let at = *self.at.get_or_insert_with(|| {
                line.hands.push(wake);
                line.hands.len() as u32 - 1
            });
            if let Some(input) = line.items.pop_front() {
                task::ready!(cell.first(input, turn, self.show.clone()));
            }
            let (line, ..) = turn.open(&self.line.0);
            if line.items.is_empty() {
                line.rest.wake(at).wake();
            } else {
                wake.wake();
            }
            task::Poll::Pending
        })
    }
}
