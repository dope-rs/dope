use crate::conn::{
    output::control::encode,
    stream::state::transmit::{
        self,
        log::{self, Cursor, Group, Node, Position, Probe, ProbeWork, Retry, RetryWork, journal},
    },
};
use o3::depot::queue::links;
use std::num;

pub(in crate::conn) struct Scan<'a, const PROBE: bool> {
    journal: &'a journal::Journal,
    group: links::Index,
    node: links::Index,
}

impl<'a, const PROBE: bool> Scan<'a, PROBE> {
    pub(in crate::conn::stream::state::transmit::log) fn first(
        journal: &'a journal::Journal,
    ) -> Option<Self> {
        let group = (if PROBE {
            &journal.queues.probe.chain
        } else {
            &journal.queues.retry
        })
        .first()?;
        Some(unsafe { Self::head(journal, group) })
    }

    fn bind(journal: &'a journal::Journal, position: Position) -> Option<Self> {
        let group = journal
            .groups
            .get(position.group.index(), position.group.generation())?;
        let group_at = log::raw::index(position.group);
        if !(if PROBE { &group.probe } else { &group.retry }).is_linked(group_at.get()) {
            return None;
        }
        let node = journal
            .nodes
            .get(position.node.index(), position.node.generation())?;
        let node_at = log::raw::index(position.node);
        if !node.delivery.is_linked(node_at.get()) || node.group != position.group {
            return None;
        }
        Some(Self {
            journal,
            group: group_at,
            node: node_at,
        })
    }

    unsafe fn head(journal: &'a journal::Journal, group: links::Index) -> Self {
        let state = unsafe { log::raw::group_ref(&journal.groups, group) }.1;
        let node = unsafe {
            (if PROBE {
                &state.nodes.inflight
            } else {
                &state.nodes.retry
            })
            .front_key()
        };
        Self {
            journal,
            group,
            node,
        }
    }

    pub(in crate::conn::stream::state::transmit::log) fn position(&self) -> Position {
        let (node, value) = unsafe { log::raw::node_ref(&self.journal.nodes, self.node) };
        Position {
            group: value.group,
            node,
        }
    }

    fn row(mut self) -> (Position, &'a Group, &'a Node, Option<Self>) {
        let (_, group) = unsafe { log::raw::group_ref(&self.journal.groups, self.group) };
        let (key, node) = unsafe { log::raw::node_ref(&self.journal.nodes, self.node) };
        let position = Position {
            group: node.group,
            node: key,
        };
        let next = if let Some(at) = node.delivery.next_index() {
            self.node = at;
            Some(self)
        } else {
            (if PROBE { &group.probe } else { &group.retry })
                .next_index()
                .map(|at| unsafe { Self::head(self.journal, at) })
        };
        (position, group, node, next)
    }
}

impl Scan<'_, false> {
    /// # Safety
    /// Selected rows and original stream owners remain retained through packet admission.
    pub(in crate::conn) unsafe fn retry<'d, W: encode::raw::Transaction>(
        state: &mut transmit::State<'d>,
        work: &mut RetryWork<'_>,
        selected: &[journal::Entry],
        frames: &mut W,
        limit: usize,
    ) -> Result<Option<Retry>, W::ExactError> {
        let room = limit.saturating_sub(frames.as_ref().len());
        loop {
            let retired = 'scan: {
                let mut next = match work.cursor {
                    Cursor::Start => Scan::<false>::first(&state.deliveries),
                    Cursor::At(position) => Scan::<false>::bind(&state.deliveries, position),
                    Cursor::End => None,
                };
                while let Some(left) = work.remaining.checked_sub(1) {
                    *work.remaining = left;
                    let Some(scan) = next else { return Ok(None) };
                    let (position, group, node, after) = scan.row();
                    next = after;
                    work.cursor = match &next {
                        Some(scan) => Cursor::At(scan.position()),
                        None => Cursor::End,
                    };
                    let retry = Retry(position.node);
                    if usize::from(node.wire_len.get()) > room
                        || selected.iter().any(
                            |item| matches!(item, journal::Entry::Retry(seen) if *seen == retry),
                        )
                    {
                        continue;
                    }
                    // SAFETY: this retained journal node's wire length fits the same suffix.
                    if unsafe {
                        transmit::raw::replay(&mut state.map, group.owner, node.range, frames)?
                    } {
                        return Ok(Some(retry));
                    }
                    break 'scan retry;
                }
                return Ok(None);
            };
            unsafe { super::cancel_selected(&mut state.deliveries, retired.0) };
            work.cursor = Cursor::Start;
        }
    }
}

impl Scan<'_, true> {
    /// # Safety
    /// Selected rows and original stream owners remain retained through packet admission.
    pub(in crate::conn) unsafe fn probe<'d, W: encode::raw::Transaction>(
        state: &mut transmit::State<'d>,
        work: &mut ProbeWork,
        selected: &[journal::Entry],
        frames: &mut W,
        limit: usize,
    ) -> Result<Option<Probe>, W::ExactError> {
        loop {
            let retired = 'scan: {
                let Some(cursor) = work.cursor else {
                    return Ok(None);
                };
                let mut next = Scan::<true>::bind(&state.deliveries, cursor);
                while let Some(scan) = next {
                    let (position, group, node, after) = scan.row();
                    next = after;
                    work.cursor = next.as_ref().map(Scan::position);
                    let Some(carriers) = node.carriers.checked_add(1).and_then(num::NonZero::new)
                    else {
                        continue;
                    };
                    let probe = Probe {
                        key: position.node,
                        carriers,
                    };
                    if selected
                        .iter()
                        .any(|item| matches!(item, journal::Entry::Probe(seen) if *seen == probe))
                    {
                        continue;
                    }
                    if usize::from(node.wire_len.get())
                        > limit.saturating_sub(frames.as_ref().len())
                    {
                        return Ok(None);
                    }
                    // SAFETY: this retained journal node's wire length fits the same suffix.
                    if unsafe {
                        transmit::raw::replay(&mut state.map, group.owner, node.range, frames)?
                    } {
                        return Ok(Some(probe));
                    }
                    break 'scan probe;
                }
                return Ok(None);
            };
            unsafe { super::cancel_selected(&mut state.deliveries, retired.key) };
            work.cursor = state.deliveries.queues.probe.cursor;
        }
    }
}

const _: () = {
    assert!(std::mem::size_of::<Scan<'static, false>>() <= 48);
    assert!(
        std::mem::size_of::<Option<Scan<'static, false>>>()
            == std::mem::size_of::<Scan<'static, false>>()
    );
    assert!(
        std::mem::size_of::<Scan<'static, true>>() == std::mem::size_of::<Scan<'static, false>>()
    );
};
