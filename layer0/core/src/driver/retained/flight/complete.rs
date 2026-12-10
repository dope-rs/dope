use dope_sys::{
    io::reactor::{complete::flags::Flow, event::kind},
    table::token::host,
};

use crate::{
    driver::{
        self, receive,
        result::poll::fault::Observation,
        retained::flight::{self, GENERATION_BITS, INDEX_BITS, Target, storage},
        route::{self, kind::Any},
    },
    io::{
        event::net::{Owned, accept, socket},
        fd::handles,
        transfer::Len,
    },
};

#[must_use = "a validated flight completion must be committed"]
pub struct Complete<'d> {
    pub(super) completion: storage::Complete<'d, Target, INDEX_BITS, GENERATION_BITS>,
    pub(super) driver: driver::Invariant<'d>,
    pub(super) echo: flight::Echo,
}

impl<'d> host::Flight for Complete<'d> {
    type Key = flight::Echo;
    type Route = route::Route;
    type Token = route::Token;
    type Target<K: kind::Flight> = route::Erased<'d, K>;
    type Length = Len;
    type Descriptor = handles::Descriptor<'d>;
    type AcceptFailure = accept::Failure;
    type Created = handles::CreatedSlot<'d>;
    type SocketFailure = socket::Failure;
    type Exhausted = receive::Exhausted<'d>;
    type Owned = Owned<'d>;
    type Observation = Observation;
    type Fault = <flight::Arena as host::raw::Drain>::Fault;
    type Reported = <flight::Arena as host::raw::Drain>::Reported;

    fn finish(self) {
        self.completion.finish();
    }

    fn end(self, flow: Flow) -> Self::Key {
        if flow == Flow::Last {
            self.completion.finish();
        }
        self.echo
    }

    fn routing(&self) -> (kind::Native, Self::Route) {
        let target = self.completion.value();
        (target.kind, target.route)
    }

    fn target<K: kind::Flight>(&self, _: kind::Witness<K>) -> Self::Target<K> {
        self.completion.value().bind(self.driver, self.echo)
    }

    fn settle<K: kind::Flight>(self, _: kind::Witness<K>, flow: Flow) -> Self::Target<K> {
        self.completion.settle(flow).bind(self.driver, self.echo)
    }

    fn reject(self, flow: Flow) -> Self::Token {
        let target = self.completion.settle(flow);
        target.token::<Any>(target.route)
    }

    fn owned(
        self,
        _: kind::Witness<kind::SendOwned>,
        result: Result<Len, crate::Errno>,
    ) -> Self::Owned {
        Owned::new(self.completion, self.driver, result)
    }
}
