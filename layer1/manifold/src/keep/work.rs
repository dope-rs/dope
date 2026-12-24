use crate::keep;

/// the state of a message, new or kept from an earlier turn
pub enum Work<'t, W> {
    New(keep::New<'t, W>),
    Kept(&'t mut W),
}

impl<'t, A, B> Work<'t, (A, B)> {
    pub const fn one(self) -> Work<'t, A> {
        match self {
            Self::New(keep::New { own, kept }) => Work::New(keep::New {
                own: &mut own.0,
                kept,
            }),
            Self::Kept(own) => Work::Kept(&mut own.0),
        }
    }
}

impl<'t, W> Work<'t, W> {
    pub(super) const fn of(own: &'t mut W, kept: &'t mut bool) -> Self {
        if *kept {
            Self::Kept(own)
        } else {
            Self::New(keep::New { own, kept })
        }
    }

    pub const fn keep(self) -> &'t mut W {
        match self {
            Self::New(new) => new.keep(),
            Self::Kept(own) => own,
        }
    }

    pub const fn lend(&mut self) -> Work<'_, W> {
        match self {
            Self::New(new) => Work::of(new.own, new.kept),
            Self::Kept(own) => Work::Kept(own),
        }
    }
}
