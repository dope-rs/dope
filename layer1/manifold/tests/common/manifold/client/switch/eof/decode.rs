use std::{cell::Cell, rc::Rc};

use dope_manifold::client::session::codec::{Codec, staging::Buffered};
use o3::buffer::resident::{self, staging};

use crate::common::manifold::client::switch;

pub struct Decode {
    pub(crate) parses: Rc<Cell<usize>>,
    pub(crate) finishes: Rc<Cell<usize>>,
}

pub struct Head;

pub struct ParseState {
    pub(crate) parses: usize,
    pub(crate) finishes: usize,
}

impl Codec for Decode {
    type Staging = Buffered;

    fn staging(&self) -> Result<staging::Plan, staging::Error> {
        staging::Plan::new(1, 2)
    }

    type State<'d, P: resident::Payer> = ParseState;

    type Storage<S> = S;

    fn input<'d, S, P: resident::Payer>(
        &self,
        source: S,
        _: resident::Budget<'d, P>,
    ) -> (S, ParseState) {
        (
            source,
            ParseState {
                parses: 0,
                finishes: 0,
            },
        )
    }
}

impl Decode {
    pub(super) fn parsed(&self, state: &mut ParseState) -> Result<(), switch::Error> {
        state.parses += 1;
        let parses = self.parses.get();
        if state.parses != parses + 1 || parses != 0 {
            return Err(switch::Error::ParseCount {
                actual: state.parses,
                recorded: parses,
            });
        }
        self.parses.set(parses + 1);
        Ok(())
    }

    pub(super) fn finish(
        &self,
        state: &mut ParseState,
        bytes: &[u8],
    ) -> Result<Head, switch::Error> {
        if bytes != b"T" {
            return Err(switch::Error::TerminalBytes(bytes.to_vec()));
        }
        state.finishes += 1;
        let finishes = self.finishes.get();
        if state.finishes != finishes + 1 || finishes >= 2 {
            return Err(switch::Error::FinishCount {
                actual: state.finishes,
                recorded: finishes,
            });
        }
        self.finishes.set(finishes + 1);
        Ok(Head)
    }
}
