use crate::desk::{self, lanes};
use dope::wake;
use o3::{data::line, proof::outcome};

/// the right to take questions and to answer them
pub struct Lane<'d, U: desk::Pool> {
    pub(crate) at: line::Key<lanes::Crew<'d, U>>,
}

impl<'d, U: desk::Pool> Lane<'d, U> {
    #[inline(always)]
    pub fn pull<'a>(
        &'a mut self,
        desk: &'a mut desk::Desk<'d, U>,
        wake: wake::Wake<'d>,
    ) -> Option<crate::desk::Next<'a, 'd, U>> {
        let (lane, crews) = (self.at, &mut desk.lanes.crews);
        let crew = &mut crews.rows[lane];
        let line = crew.line();
        if let lanes::Pin::Free(share) | lanes::Pin::Held(_, share) = &mut crew.pin
            && let Ok(sure) = share.take()
            && let Some(at) = crews.stands[line].asks.front()
        {
            crew.wake = Some(wake);
            return Some(crate::desk::Next::Query(crate::desk::Pull {
                desk,
                lane,
                at,
                line,
                sure,
                number: (),
            }));
        }
        self.grant(desk, wake)
    }

    /// the first question, for a lane that takes one at a time
    pub(crate) fn first<'a>(
        &'a mut self,
        desk: &'a mut desk::Desk<'d, U>,
    ) -> Option<crate::desk::Pull<'a, 'd, U, ()>> {
        use crate::desk::lanes::Sure;
        let crews = &desk.lanes.crews;
        let crew = &crews.rows[self.at];
        let sure = Sure::one(crew.free.count()).ok()?;
        let line = crew.line();
        let at = crews.stands[line].asks.front()?;
        Some(crate::desk::Pull {
            desk,
            lane: self.at,
            at,
            line,
            sure,
            number: (),
        })
    }

    /// a new share, or the end of the turn
    #[inline(never)]
    fn grant<'a>(
        &'a mut self,
        desk: &'a mut desk::Desk<'d, U>,
        wake: wake::Wake<'d>,
    ) -> Option<crate::desk::Next<'a, 'd, U>> {
        let (lane, crews) = (self.at, &mut desk.lanes.crews);
        let crew = &mut crews.rows[lane];
        if crew.peer.life == lanes::Life::Gone {
            return None;
        }
        crew.wake = Some(wake);
        if matches!(crew.pin, lanes::Pin::Reset) {
            return None;
        }
        let free = crew.free.count();
        if free == 0 {
            return None;
        }
        if crews.call == Some(lane) {
            let line = crew.line();
            let sure = match &mut crew.pin {
                lanes::Pin::Left(why) => {
                    let why = *why;
                    crew.pin = lanes::Pin::Reset;
                    crews.call = None;
                    return Some(crate::desk::Next::Reset(why));
                }
                lanes::Pin::Free(share) | lanes::Pin::Held(_, share) => {
                    share.renew(free);
                    share.take()
                }
                lanes::Pin::Reset | lanes::Pin::Late => Err(outcome::Dry),
            };
            if let Ok(sure) = sure
                && let Some(at) = crews.stands[line].asks.front()
            {
                return Some(crate::desk::Next::Query(crate::desk::Pull {
                    desk,
                    lane,
                    at,
                    line,
                    sure,
                    number: (),
                }));
            }
            crews.recall();
        }
        desk.lanes.park(lane);
        None
    }

    /// the number of an order whose asker has left
    pub fn gone(&mut self, desk: &mut desk::Desk<'d, U>) -> Option<u8> {
        desk.lanes.crews.rows[self.at].left.pop()
    }

    /// the lane is up, and free of the asker that kept it
    pub fn clean(&mut self, desk: &mut desk::Desk<'d, U>) {
        let (lane, all) = (self.at, &mut desk.lanes);
        if all.crews.rows[lane].peer.life == lanes::Life::Dial {
            all.proven(lane);
        }
        if let lanes::Pin::Reset = all.crews.rows[lane].pin {
            use crate::desk::lanes::Share;
            all.hand(lane, lanes::Pin::Free(Share::NONE));
        }
    }

    /// its peer takes no more questions: it ends with those it has, and another may be dialled at once
    pub fn last(&self, desk: &mut desk::Desk<'d, U>) {
        desk.lanes.last(self.at);
    }

    /// a slow lane goes behind the others of its line
    pub fn late(&self, desk: &mut desk::Desk<'d, U>) {
        let (lane, all) = (self.at, &mut desk.lanes);
        let crew = &all.crews.rows[lane];
        if crew.peer.life != lanes::Life::Up || crew.is_kept() {
            return;
        }
        all.crews.unlink(lane, &mut all.wants);
        all.hand(lane, lanes::Pin::Late);
    }

    /// asks to close: one lane of a warm group at a time
    pub fn quit(&self, desk: &mut desk::Desk<'d, U>) -> Result<(), outcome::Dry> {
        use crate::desk::lanes::Quit;
        let peer = &desk.lanes.crews.rows[self.at].peer;
        let crowd = &mut desk.lanes.crowds.rows[peer.group.at];
        if !U::WARM
            || peer.life != lanes::Life::Up
            || crowd.lanes.live.sum() < 2
            || crowd.quit.is_some()
        {
            return Err(outcome::Dry);
        }
        crowd.quit = Some(Quit::Lane(self.at.number()));
        Ok(())
    }

    /// the index of the group it was dialled for
    pub fn serves(&self, desk: &desk::Desk<'d, U>) -> usize {
        let peer = &desk.lanes.crews.rows[self.at].peer;
        peer.group.at.number() as usize
    }

    /// its number, if the group has a fixed or limited count
    pub fn number(&self, desk: &desk::Desk<'d, U>) -> Option<u32> {
        let number = desk.lanes.crews.rows[self.at].peer.number?;
        Some(u32::from(number.get().get() - 1))
    }
}
