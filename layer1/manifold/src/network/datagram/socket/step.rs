#[derive(Clone, Copy)]
pub enum Step {
    Application,
    Receive,
    Send,
}

impl Step {
    pub(super) fn next(self) -> Self {
        match self {
            Self::Application => Self::Receive,
            Self::Receive => Self::Send,
            Self::Send => Self::Application,
        }
    }
}
