use crate::client::session::response::{Direct, flow};

pub enum Effect {
    Committed,
    Close,
    Yield,
    Blocked,
}

impl Direct {
    pub(super) fn record(self, state: &mut impl flow::Policy, eof: bool, end: flow::End) -> Effect {
        let (record, effect) = match (self, end) {
            (Self::Committed, flow::End::Continue) => (flow::Record::Done, Effect::Committed),
            (Self::Committed, flow::End::Close) => (flow::Record::Done, Effect::Close),
            (Self::RetryInput, _) => (flow::Record::Blocked, Effect::Blocked),
        };
        state.record(eof, record);
        effect
    }
}
