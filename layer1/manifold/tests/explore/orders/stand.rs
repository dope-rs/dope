use crate::desk;
use dope::timer;
use o3::proof::region;

pub(super) struct World(pub(super) u32);

impl desk::Pool for World {
    type Query = ();
    type Reply = ();
    type Fault = crate::desk::Miss;
    type Pin = ();
    type Own = ();
    const DEPTH: usize = 1;
    const UP: usize = 0;
    const MOST: u32 = 1;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(100), timer::Span::ms(1000))
        .within(timer::Span::ms(30_000));
    const WARM: bool = true;
    const WHOLE: bool = true;
    const ENDLESS: bool = false;
}

impl region::Enter<()> for World {
    type Bed<'d> = ();
    type Payout = ();

    fn run<'d>(mut self, seed: region::Sprout<'d, ()>, _: &'d mut (), _: &'d mut ())
    where
        Self: 'd,
    {
        use crate::{desk::Desk, search::salt};
        use dope_test::Clock;
        use std::net::SocketAddr;
        let path = self.0;
        let (mut desk, _) = Desk::<Self>::open(seed, 2, salt(), ());
        let groups = [0, 1].map(|i| desk.group(i).expect("group"));
        let peers = [0, 1, 2, 3, 4].map(|p| (&SocketAddr::from(([127, 0, 0, 1], p))).into());
        let mut sizes = [2, 1];
        for (i, group) in groups.into_iter().enumerate() {
            group.hold(&mut desk, sizes[i]);
            group.aim(
                &mut desk,
                if i == 0 { &peers[..2] } else { &peers[4..] },
                None,
            );
        }
        let group = desk.group(0).expect("group");
        let mut lanes = [0; 3].map(|_| desk.lanes.crews.hire(group));
        let mut rows = [None; 3];
        let mut paused = [false; 2];
        let mut base = 0;
        let mut now = Clock::tick(0);
        for turn in 0..=5 {
            use crate::desk::lanes::Loss;
            let mut numbers = [0u32; 2];
            let mut counts = [0; 2];
            let mut pending = [false; 2];
            for (at, slot) in rows.iter_mut().enumerate() {
                if slot.is_none()
                    && let Some(need) = desk.lanes.crowds.want(&desk.lanes.wants, now)
                {
                    let port = desk.lanes.dial(at as u32, need, now).0.into_std().port() as usize;
                    let group = usize::from(port == 4);
                    assert!(group == 1 || (base..base + 2).contains(&port));
                    assert!(!paused[group], "path {path} turn {turn} group {group}");
                    *slot = Some((group, false, now));
                }
                let Some((group, up, _)) = *slot else {
                    continue;
                };
                counts[group] += 1;
                if let Some(number) = lanes[at].number(&desk) {
                    assert!(number < sizes[group]);
                    assert_eq!(numbers[group] & (1 << number), 0);
                    numbers[group] |= 1 << number;
                }
                if !up {
                    assert!(!pending[group]);
                    pending[group] = true;
                }
            }
            assert!(desk.lanes.crowds.want(&desk.lanes.wants, now).is_none());
            for i in 0..2 {
                assert_eq!(numbers[i].count_ones(), sizes[i].min(counts[i]));
                assert!(paused[i] || pending[i] || numbers[i].count_ones() == sizes[i]);
            }
            if turn == 5 {
                break;
            }
            let action = self.0 % 7;
            self.0 /= 7;
            match action {
                0..=2 => {
                    let at = action as usize;
                    if let Some((group, up, begun)) = rows[at].take() {
                        if up {
                            desk.lose::<()>(action, crate::desk::Miss::Lost, Loss::Lost, now);
                        } else {
                            use dope_sys::kernel::Error;
                            desk.refuse::<()>(action, Error::ECONNREFUSED, now);
                        }
                        paused[group] |= up || begun == now;
                    }
                }
                3 => {
                    for (at, slot) in rows.iter_mut().enumerate() {
                        if let Some((group, up, _)) = slot
                            && !*up
                        {
                            assert!(desk.lanes.come(at as u32).is_ok());
                            lanes[at].clean(&mut desk);
                            *up = true;
                            paused[*group] = false;
                        }
                    }
                }
                4 => {
                    base ^= 2;
                    groups[0].aim(&mut desk, &peers[base..base + 2], None);
                    for (at, slot) in rows.iter_mut().enumerate() {
                        if matches!(slot, Some((0, ..))) {
                            desk.lose::<()>(at as u32, crate::desk::Miss::Lost, Loss::Given, now);
                            *slot = None;
                        }
                    }
                }
                5 => {
                    sizes[0] = 3 - sizes[0];
                    groups[0].hold(&mut desk, sizes[0]);
                }
                _ => {
                    now = Clock::end(now, timer::Span::ms(2_000));
                    paused = [false; 2];
                }
            }
        }
    }
}
