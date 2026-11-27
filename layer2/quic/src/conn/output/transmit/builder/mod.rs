use crate::conn::stream::state::transmit::{
    log::journal::{self, Entry},
    queue,
};

use o3::depot::array;

pub(in crate::conn) mod ack;
pub(super) mod app;
pub(in crate::conn) mod crypto;

use crate::{
    conn::{
        self,
        output::{
            self,
            control::{
                self, encode,
                journal::{cursor, probes},
            },
            transmit::{self, packet::plan::Body},
        },
        wire::path,
    },
    proto::recovery::numbers,
    stream,
    wire::{
        frame,
        packet::{self, header, header::widths, kind},
        varint,
    },
};

/// Bounded packet records retained once for the enclosing emission scope.
pub(in crate::conn::output::transmit) struct Records {
    pub(super) controls: array::Vec<encode::Written, { conn::PACKET_CONTROL_CAPACITY }>,
    pub(super) streams: array::Vec<Entry, { conn::PACKET_STREAM_CAPACITY }>,
}

impl Records {
    pub(in crate::conn::output::transmit) const fn new() -> Self {
        Self {
            controls: array::Vec::new(),
            streams: array::Vec::new(),
        }
    }

    pub(super) fn clear(&mut self) {
        self.controls = array::Vec::new();
        self.streams = array::Vec::new();
    }

    pub(super) fn track<'a, 'd, B: stream::Recv>(
        &'a mut self,
        table: &'a mut output::journals::Table,
        state: &'a mut conn::stream::State<'d, B>,
        control: &'a mut control::Pending,
        local: &'a mut path::local::State,
        number: &numbers::Packet,
        plan: &Body,
    ) -> Result<
        output::journals::Reserve<'a, 'd, B>,
        transmit::Admission<crate::security::crypto::Dimensions>,
    > {
        let scope =
            journal::Scope::try_new(&mut state.transmit, &mut self.streams).map_err(|error| {
                match error {
                    journal::ReserveError::Capacity { reason, records } => {
                        transmit::Admission::Stream { records, reason }
                    }
                    journal::ReserveError::Credit { sent, additional } => {
                        transmit::Admission::StreamCredit { sent, additional }
                    }
                }
            })?;
        output::journals::Reserve::try_new(
            table,
            &mut self.controls,
            scope,
            control,
            &mut state.receive,
            &mut state.peer_initiated,
            local,
            plan.epoch,
            number.protected(),
        )
        .map_err(|(reason, demand)| {
            let (controls, streams) = demand.counts();
            transmit::Admission::Packet {
                space: plan.epoch,
                number: number.protected(),
                controls,
                streams,
                reason,
            }
        })
    }

    pub(super) fn reserve<'a, 'd, 'tx, B: stream::Recv>(
        &'a mut self,
        table: &'a mut output::journals::Table,
        state: &'a mut conn::stream::State<'d, B>,
        control: &'a mut control::Pending,
        local: &'a mut path::local::State,
        number: &numbers::Packet,
        plan: &Body,
        selected: Option<crate::conn::wire::crypto::tx::Selection<'tx>>,
    ) -> Result<
        (
            Option<output::journals::Reserve<'a, 'd, B>>,
            Option<crate::conn::wire::crypto::tx::Prepared<'tx>>,
        ),
        transmit::Admission<crate::security::crypto::Dimensions>,
    > {
        let tracked = plan.flags.is_in_flight()
            || !self.controls.is_empty()
            || !self.streams.is_empty()
            || plan.flags.is_early()
            || selected.is_some()
            || plan.path.pmtud_probe.is_some();
        let journal = if tracked {
            Some(self.track(table, state, control, local, number, plan)?)
        } else {
            None
        };
        let crypto = match selected {
            Some(selected) => {
                Some(
                    selected
                        .try_prepare()
                        .map_err(|_| transmit::Admission::Crypto {
                            needed: 1,
                            reason: o3::depot::capacity::Reason::Full,
                        })?,
                )
            }
            None => None,
        };
        Ok((journal, crypto))
    }
}

pub(in crate::conn) struct Builder<'a, 'd, const DOMAIN: u8, B: stream::Recv> {
    pub(super) egress: &'a mut output::Egress,
    pub(super) control: &'a mut control::Pending,
    pub(super) path: &'a mut path::State,
    pub(super) state: &'a mut conn::stream::State<'d, B>,
    pub(super) receive: &'a mut conn::ReceiveState<B>,
    pub(super) peer: &'a mut conn::PeerState,
    pub(super) records: &'a mut Records,
}

enum Selection {
    Empty,
    Ready,
}

impl<'a, 'd, const DOMAIN: u8, B: stream::Recv> Builder<'a, 'd, DOMAIN, B> {
    pub(in crate::conn::output::transmit) fn limit_for<K: kind::Long>(
        path: &path::State,
        max: usize,
        pn_len: u8,
    ) -> usize {
        let peer = path.peer.id().len();
        let local = path.local.cid().len();
        if K::TYPE == packet::LONG_INITIAL {
            Self::initial_for(peer, local, path.origin.initial().len(), max, pn_len)
        } else {
            let fixed = 1 + 4 + 1 + peer + 1 + local + usize::from(pn_len);
            Self::long_limit::<K>(fixed, max, pn_len)
        }
    }

    fn long_limit<K: kind::Long>(fixed: usize, max: usize, pn_len: u8) -> usize {
        let minimum = K::MIN_LENGTH_WIDTH.into_usize();
        let payload = max.saturating_sub(fixed + conn::TAG_LEN + minimum);
        let length = usize::from(pn_len) + payload + conn::TAG_LEN;
        let width = varint::VarInt::width(length).max(minimum);
        max.saturating_sub(fixed + conn::TAG_LEN + width)
    }

    pub(in crate::conn) fn initial_for(
        peer: usize,
        local: usize,
        token: usize,
        max: usize,
        pn_len: u8,
    ) -> usize {
        let fixed = 1
            + 4
            + 1
            + peer
            + 1
            + local
            + varint::VarInt::width(token)
            + token
            + usize::from(pn_len);
        Self::long_limit::<kind::Initial>(fixed, max, pn_len)
    }

    pub(in crate::conn::output::transmit) fn short_for(
        path: &path::State,
        max: usize,
        encoding: widths::Encoding,
        route: path::OutputRoute,
    ) -> usize {
        let width = widths::Width::from_pn(encoding);
        let limit =
            max.saturating_sub(1 + path.output().cid(route).len() + width.get() + conn::TAG_LEN);
        if limit < header::Payload::new(1, width).get() {
            0
        } else {
            limit
        }
    }

    pub(in crate::conn::output::transmit) fn select<'pending, const MASK: u16>(
        records: &mut cursor::Cursor<'pending, MASK>,
        route: path::OutputRoute,
    ) -> Option<encode::Selected<'pending>> {
        records.find(|selected| selected.path() == route.path())
    }

    fn can_track(&self) -> bool {
        transmit::permit::can_track(self.egress, &self.state.transmit.deliveries)
    }

    fn send_limit(&self, request: usize) -> Option<usize> {
        transmit::permit::send_limit(
            &self.egress.activity,
            self.path.output().max_overhead(),
            request,
        )
    }

    fn probe<W: encode::Transaction>(
        &mut self,
        frames: &mut W,
        limit: usize,
        commit: &mut Body,
    ) -> Result<(), transmit::Admission> {
        while let Some(vacant) = self.records.controls.vacancy() {
            let next =
                probes::Probes::new(&*self.control).next(conn::Epoch::Application, |selected| {
                    vacant
                        .as_slice()
                        .iter()
                        .any(|entry| entry.handle() == selected.handle())
                });
            let Some(selected) = next else {
                break;
            };
            let Some(encode::Write::Done(written)) = encode::Encoder::new(&self.path)
                .encode(frames, limit, selected)
                .map_err(|error| transmit::Admission::Payload {
                    error,
                    requested: limit,
                })?
            else {
                break;
            };
            vacant.insert(written);
            commit.flags.set_elicit(true);
        }
        Ok(())
    }

    unsafe fn write_streams<const EARLY: bool, W: encode::Transaction>(
        &mut self,
        frames: &mut W,
        limit: usize,
        commit: &mut Body,
    ) -> Result<(), transmit::Admission> {
        use crate::stream::send;

        let unbound = EARLY && self.peer.transport_params.is_none();
        let state = &mut self.state.transmit;
        let len = state.scratch_pending.len();
        let mut next = 0;
        let mut count = 0;
        let mut fresh = 0;
        loop {
            if next == len {
                if count == 0 {
                    state.scratch_consumed = true;
                }
                break;
            }
            let Some(vacancy) = self.records.streams.vacancy() else {
                break;
            };
            if !state.deliveries.has_room(count + 1) {
                break;
            }
            let index = usize::from(state.scratch_start) + next;
            let index = if index >= len { index - len } else { index };
            // SAFETY: the same frozen snapshot has start < len and next < len.
            let handle = unsafe { *state.scratch_pending.get_unchecked(index) };
            next += 1;
            let Some(mut occupied) = state.map.occupied(handle) else {
                continue;
            };
            let (credit, boundary) = {
                let entry = occupied.state();
                let view = entry.view();
                (
                    entry
                        .credit()
                        .limit()
                        .get()
                        .saturating_sub(view.next_offset().get()),
                    view.boundary(0),
                )
            };
            let budget = if unbound {
                u64::MAX
            } else {
                state.peer.budget(fresh)
            };
            let flow = credit.min(budget);
            if flow == 0 && matches!(boundary, send::Boundary::More) {
                if !EARLY {
                    let pending = occupied.state().view().has_pending();
                    if budget == 0
                        && let Some(control) = self.records.controls.vacancy()
                        && !control
                            .as_slice()
                            .iter()
                            .any(|item| item.kind() == frame::Kind::DataBlocked)
                        && let Some(selected) =
                            control::Blocked::new(&mut self.control, &mut state.peer.data_credit)
                                .try_data()?
                        && let Some(encode::Write::Done(written)) = encode::Encoder::new(&self.path)
                            .encode(frames, limit, selected)
                            .map_err(|error| transmit::Admission::Payload {
                                error,
                                requested: limit,
                            })?
                    {
                        control.insert(written);
                        commit.flags.set_elicit(true);
                    }
                    if credit == 0
                        && pending
                        && let Some(control) = self.records.controls.vacancy()
                        && let Some(selected) =
                            control::Blocked::new(&mut self.control, &mut occupied).try_stream()?
                        && let Some(encode::Write::Done(written)) = encode::Encoder::new(&self.path)
                            .encode(frames, limit, selected)
                            .map_err(|error| transmit::Admission::Payload {
                                error,
                                requested: limit,
                            })?
                    {
                        control.insert(written);
                        commit.flags.set_elicit(true);
                    }
                }
                continue;
            }
            let room = limit.saturating_sub(
                frames
                    .as_ref()
                    .len()
                    .saturating_add(conn::STREAM_FRAME_OVERHEAD),
            );
            let take = flow.min(room as u64) as usize;
            if take == 0 && matches!(boundary, send::Boundary::More) {
                break;
            }
            let entry = occupied.state();
            if !matches!(entry.phase(), queue::Phase::Open | queue::Phase::Marked) {
                continue;
            }
            if !entry.view().has_pending() {
                continue;
            }
            // SAFETY: take leaves the maximum STREAM header in this same
            // admitted packet; the original occupied entry issues the source.
            let Some((owner, written)) =
                unsafe { occupied.write(take, frames, limit) }.map_err(|error| {
                    transmit::Admission::Payload {
                        error: error.into(),
                        requested: limit,
                    }
                })?
            else {
                break;
            };
            fresh += u64::from(written.len());
            vacancy.insert(Entry::Fresh(journal::Written::new(owner, written)));
            count += 1;
            commit.flags.set_elicit(true);
            if EARLY && limit.saturating_sub(frames.as_ref().len()) <= conn::STREAM_FRAME_OVERHEAD {
                break;
            }
        }
        Ok(())
    }
}

fn put<const MASK: u16, W: encode::Transaction>(
    records: Option<cursor::Cursor<'_, MASK>>,
    controls: &mut array::Vec<encode::Written, { conn::PACKET_CONTROL_CAPACITY }>,
    path: &path::State,
    out: &mut W,
    limit: usize,
    commit: &mut Body,
) -> Result<Selection, transmit::Admission> {
    let Some(mut records) = records else {
        return Ok(Selection::Empty);
    };
    let mut result = Selection::Empty;
    while let Some(vacant) = controls.vacancy() {
        let Some(selected) = records.find(|selected| selected.path() == commit.path.route.path())
        else {
            break;
        };
        result = Selection::Ready;
        let Some(encode::Write::Done(written)) = encode::Encoder::new(path)
            .encode(out, limit, selected)
            .map_err(|error| transmit::Admission::Payload {
                error,
                requested: limit,
            })?
        else {
            break;
        };
        vacant.insert(written);
        commit.flags.set_elicit(true);
    }
    Ok(result)
}
