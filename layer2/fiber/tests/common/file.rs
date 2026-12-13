use std::{
    cell::Cell,
    num::NonZero,
    os::fd::{AsRawFd as _, RawFd},
};

use dope::{
    core::{
        Backend, Errno,
        dope_sys::io::{fd::Fd as _, file::metadata::Identity},
        driver::{
            route::KeyTag,
            schedule::app::Work,
            settings::{self, claim::Needs, errors},
        },
        io::{event::Kind, fs},
    },
    manifold::file::read,
};
use dope_test::{harness::signals::LocalGateRef, turn::replay::Direct};
use o3::{
    base::Either,
    buffer::{
        self, resident, storage,
        write::{Commit, SpareExt},
    },
    mem::Return,
};

pub struct Capture<'a, 'd>(pub &'a Cell<Option<storage::Owned<resident::Budget<'d>>>>);

impl<'d> Return for Capture<'_, 'd> {
    type Item = storage::Owned<resident::Budget<'d>>;

    fn return_item(self, mut item: Self::Item) {
        buffer::raw::Target::truncate(&mut item, 0);
        let mut spare = SpareExt::spare(&mut item);
        spare.fill(0);
        Commit::commit(spare);
        self.0.set(Some(item));
    }
}

pub struct Profile;

impl Profile {
    pub fn try_setup()
    -> Result<(read::Layout<KeyTag<0>>, settings::Config), Either<read::CreateError, errors::Claim>>
    {
        let layout = read::Layout::try_new(NonZero::<u32>::MIN).map_err(Either::Left)?;
        let config = Needs::from_tree(&layout)
            .and_then(|needs| needs.resolve::<Self>())
            .map_err(Either::Right)?;
        Ok((layout, config))
    }
}

impl settings::Profile for Profile {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<64, 128>();
    const SCHEDULER: settings::Schedule = settings::Schedule::fixed::<16, 1>();
    const RECEIVE: settings::Receive = settings::Receive::fixed::<2, 4096>();
}

type Ticket<'p, 'd> = read::Ticket<'p, 'd, fs::OpenRequest>;

pub enum Completion<'a, 'p, 'd> {
    Read(LocalGateRef<'a>),
    Open(&'a Cell<Option<Ticket<'p, 'd>>>, LocalGateRef<'a>),
    None,
}

pub struct Probe<'a, 'p, 'd> {
    pub submitted: &'a Cell<bool>,
    pub completion: Completion<'a, 'p, 'd>,
}

impl<'d> Direct<'d> for Probe<'_, '_, 'd> {
    type Mark = Option<(RawFd, Result<Identity, Errno>)>;

    fn submitted(&self) -> Option<&Cell<bool>> {
        Some(self.submitted)
    }

    fn select(&self, event: &Kind<'d>, _: Work<'_, 'd>) -> Self::Mark {
        match (event, &self.completion) {
            (Kind::Read(done), Completion::Read(finished)) if done.outcome().is_ok() => {
                finished.hit();
                None
            }
            (Kind::Open(done), Completion::Open(ticket, stopped))
                if let Ok(fd) = done.outcome()
                    && let Some(slot) = ticket.take() =>
            {
                drop(slot);
                stopped.hit();
                let fd = fd.as_raw_fd();
                Some((fd, Backend::identity::<Errno>(fd)))
            }
            _ => None,
        }
    }

    fn applied(&self, retired: Self::Mark, deferred: bool) {
        if let Some((fd, before)) = retired {
            let after = Backend::identity::<Errno>(fd);
            assert!(
                !deferred
                    && match (before, after) {
                        (Ok(_), Err(Errno::BAD_DESCRIPTOR)) => true,
                        (Ok(before), Ok(after)) => before != after,
                        _ => false,
                    },
                "successful Open must own a live descriptor before dispatch and release it: {before:?} -> {after:?}"
            );
        }
    }
}
