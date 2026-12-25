use crate::{pools, world};
use dope::{timer, wake};
use dope_manifold::{chore, desk, keep};
use std::{convert, marker, mem, ops};

/// count of askers, each with its own bell
pub(super) const ROWS: u32 = 20;
/// questions that one asker may have open
pub(super) const HANDS: usize = 5;

/// a chore whose rows play the acts of the test
pub(super) struct Askers<U>(pub(super) marker::PhantomData<fn(U)>);

/// one question of one asker, the first by default
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Who {
    pub(super) row: u32,
    pub(super) hand: usize,
}

impl From<u32> for Who {
    fn from(row: u32) -> Self {
        Self { row, hand: 0 }
    }
}

impl From<(u32, usize)> for Who {
    fn from((row, hand): (u32, usize)) -> Self {
        Self { row, hand }
    }
}

/// a question, and how it is asked
#[derive(Clone, Copy, Default)]
pub(super) struct Ask {
    pub(super) query: u8,
    pub(super) group: Option<usize>,
    /// bytes of the question
    pub(super) note: Option<&'static [u8]>,
    /// more bytes may follow
    pub(super) is_open: bool,
    /// keeps the lane, for this reason
    pub(super) keep: Option<u8>,
    /// on the lane kept by this hand
    pub(super) on: Option<usize>,
}

impl From<u8> for Ask {
    fn from(query: u8) -> Self {
        Self {
            query,
            ..Self::default()
        }
    }
}

/// what an asker does in its next turn
#[derive(Clone, Copy)]
pub(super) enum Act {
    Look,
    Ask(Ask),
    /// writes a note without asking
    Drop(&'static [u8]),
    /// writes more of the question
    Feed(&'static [u8]),
    /// ends the bytes of the question
    Fin,
    /// reads without taking
    See,
    Take(usize),
    More(u32),
    End,
    /// takes the reply, after `End`
    Reply,
    /// gives the kept lane back
    Free,
    /// wakes the kept lane
    Wake,
    /// leaves, and a new asker takes the row
    Quit,
}

/// the result of a look
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Seen {
    /// with the reason of a kept lane
    Idle(Option<u8>),
    Busy,
    Done(Result<u8, desk::Miss>),
}

/// what an asker saw of one question
#[derive(Clone, Debug, Default)]
pub(super) struct Note {
    pub(super) seen: Option<Seen>,
    pub(super) state: State,
    /// bytes seen or taken
    pub(super) bytes: Vec<u8>,
    /// whether each write had room
    pub(super) fed: Vec<bool>,
    pub(super) reply: Option<u8>,
}

/// the flags of an open question
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct State {
    pub(super) is_fin: bool,
    pub(super) is_sent: bool,
    pub(super) is_whole: bool,
    pub(super) is_again: bool,
}

/// messages between the test and the askers
pub(super) struct Talk<'d> {
    /// wakes all of them
    pub(super) wake: Option<wake::Wake<'d>>,
    pub(super) acts: Vec<(Who, Act)>,
    pub(super) notes: Vec<[Note; HANDS]>,
    /// rows whose bells rang
    pub(super) rung: Vec<u32>,
}

impl Default for Talk<'_> {
    fn default() -> Self {
        Self {
            wake: None,
            acts: Vec::new(),
            notes: vec![Default::default(); ROWS as usize],
            rung: Vec::new(),
        }
    }
}

type Rows<'d, U> = keep::Table<[desk::Wait<'d, U>; HANDS], ROWS>;

impl Act {
    fn play<'d, U: pools::Bytes>(
        self,
        who: Who,
        rows: &mut Rows<'d, U>,
        host: &mut world::Host<'d, U>,
        wake: wake::Wake<'d>,
    ) {
        let world::Host { desk, talk, .. } = host;
        let note = &mut talk.notes[who.row as usize][who.hand];
        let row = rows.at(who.row).expect("one of them");
        let wake = row.wake(wake);
        let wait = &mut row.own[who.hand];
        match self {
            Self::Look => note.look(wait, desk),
            Self::Ask(ask) => ask.play(who.hand, row.own, desk, wake),
            Self::Drop(bytes) => {
                let mut sheet = idle(wait, desk).note(desk);
                assert!(sheet.space().put(bytes).is_ok());
            }
            Self::Feed(bytes) => {
                let space = wait.feed(desk, wake);
                let is_in = space.is_some_and(|mut space| space.put(bytes).is_ok());
                note.fed.push(is_in);
            }
            Self::Fin => wait.fin(desk),
            Self::See => note.bytes.extend_from_slice(busy(wait, desk).bytes()),
            Self::Take(count) => note.bytes.extend_from_slice(busy(wait, desk).take(count)),
            Self::More(count) => busy(wait, desk).more(count),
            Self::End => busy(wait, desk).end(),
            Self::Reply => note.reply = wait.take(desk),
            Self::Free => idle(wait, desk).free(desk),
            Self::Wake => wait.wake(desk),
            Self::Quit => {
                talk.notes[who.row as usize] = Default::default();
                rows.at(who.row).expect("open").close(host);
                let next = rows.open(host, timer::Due::NONE).expect("the same row");
                assert_eq!(next.row(), who.row);
            }
        }
    }
}

/// a free place, or the open question in it
pub(super) type Sight<'w, 's, 'd, U> = (
    Seen,
    Result<desk::Idle<'w, 'd, U>, desk::Busy<'w, 's, 'd, U>>,
);

pub(super) fn look<'w, 's, 'd, U: pools::Bytes>(
    wait: &'w mut desk::Wait<'d, U>,
    desk: &'s desk::Desk<'d, U>,
) -> Sight<'w, 's, 'd, U> {
    use dope_manifold::desk::Look;
    match wait.look(desk) {
        Look::Idle(idle) => (Seen::Idle(idle.kept), Ok(idle)),
        Look::Busy(busy) => (Seen::Busy, Err(busy)),
        Look::Done(answer, busy) => (Seen::Done(*answer), Err(busy)),
    }
}

fn idle<'w, 'd, U: pools::Bytes>(
    wait: &'w mut desk::Wait<'d, U>,
    desk: &desk::Desk<'d, U>,
) -> desk::Idle<'w, 'd, U> {
    let (_, Ok(idle)) = look(wait, desk) else {
        panic!("one question at a time")
    };
    idle
}

fn busy<'w, 's, 'd, U: pools::Bytes>(
    wait: &'w mut desk::Wait<'d, U>,
    desk: &'s desk::Desk<'d, U>,
) -> desk::Busy<'w, 's, 'd, U> {
    let (_, Err(busy)) = look(wait, desk) else {
        panic!("nothing is asked")
    };
    busy
}

impl Ask {
    fn play<'d, U: pools::Bytes>(
        self,
        hand: usize,
        waits: &mut [desk::Wait<'d, U>; HANDS],
        desk: &mut desk::Desk<'d, U>,
        wake: wake::Wake<'d>,
    ) {
        let mut idle = if let Some(on) = self.on {
            let both = waits.get_disjoint_mut([hand, on]);
            let [wait, owner] = both.expect("two hands");
            idle(wait, desk).on(owner)
        } else {
            idle(&mut waits[hand], desk)
        };
        if let Some(at) = self.group {
            idle = idle.at(desk.group(at).expect("a group"));
        }
        if let Some(why) = self.keep {
            idle = idle.keep(why);
        }
        if let Some(bytes) = self.note {
            let mut note = idle.note(desk);
            assert_eq!(note.space().spare(), U::UP, "as long as it may be");
            assert!(note.space().put(bytes).is_ok());
            let note = if self.is_open { note.more() } else { note };
            note.ask(wake, self.query);
        } else {
            let idle = if self.is_open { idle.more() } else { idle };
            idle.ask(desk, wake, self.query);
        }
    }
}

impl Note {
    /// bytes seen or taken since the last call
    pub(super) fn heard(&mut self) -> Vec<u8> {
        mem::take(&mut self.bytes)
    }

    fn look<'d, U: pools::Bytes>(
        &mut self,
        wait: &mut desk::Wait<'d, U>,
        desk: &desk::Desk<'d, U>,
    ) {
        let (seen, sight) = look(wait, desk);
        self.seen = Some(seen);
        self.state = sight.err().map_or_else(State::default, |busy| State {
            is_fin: busy.is_fin(),
            is_sent: busy.is_sent(),
            is_whole: busy.is_whole(),
            is_again: busy.is_again(),
        });
    }
}

impl<'d, U: pools::Bytes> chore::Chore<'d> for Askers<U> {
    type Host = world::Host<'d, U>;
    type Work = Rows<'d, U>;
    type Out = convert::Infallible;

    fn turn(
        &mut self,
        rows: &mut Self::Work,
        host: &mut Self::Host,
        _: timer::Tick,
        wake: wake::Wake<'d>,
    ) -> ops::ControlFlow<Self::Out, timer::Due> {
        while rows.open(host, timer::Due::NONE).is_some() {}
        host.talk.wake = Some(wake);
        while let Some(row) = rows.ready() {
            host.talk.rung.push(row.row());
        }
        for (who, act) in mem::take(&mut host.talk.acts) {
            act.play(who, rows, host, wake);
        }
        ops::ControlFlow::Continue(timer::Due::NONE)
    }
}
