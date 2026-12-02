use crate::conn::output::control::probe;
use crate::conn::output::{control, delivery};
use crate::conn::wire::path;

impl control::Pending {
    pub(in crate::conn) const fn next_key(&self) -> std::num::NonZero<u64> {
        self.probe.next_control_key
    }

    pub(in crate::conn) const fn retired(&self) -> u64 {
        self.probe.retired
    }

    pub(in crate::conn) fn is_reset(&self) -> bool {
        self.probe.flags.is_reset()
    }

    pub(in crate::conn) fn is_retry(&self) -> bool {
        self.probe.flags.is_retry()
    }

    pub(in crate::conn) fn has_probe_work(&self) -> bool {
        self.probe.response_controls.has_pending()
            || self.probe.retirements.has_pending()
            || self.probe.challenges.has_pending()
    }

    pub(in crate::conn) fn control_path(&self, record: &delivery::Control) -> Option<path::Key> {
        match record {
            delivery::Control::PathChallenge(key) | delivery::Control::PathValidation(key) => self
                .probe
                .challenges
                .iter()
                .find(|item| item.key == *key)
                .and_then(|item| item.path),
            delivery::Control::PathResponse(key) => self
                .probe
                .response_controls
                .iter()
                .find(|response| response.key == *key)
                .and_then(|response| response.path),
            _ => None,
        }
    }

    pub(in crate::conn) fn encoded_challenge(
        &self,
        key: &probe::ControlKey,
    ) -> Option<probe::Encoded> {
        self.probe
            .challenges
            .ready()
            .iter()
            .enumerate()
            .find(|(_, item)| item.key == *key)
            .map(|(index, item)| probe::Encoded {
                data: item.data,
                position: probe::Position(index as u8),
            })
    }

    pub(in crate::conn) fn encoded_response(
        &self,
        key: &probe::ControlKey,
    ) -> Option<probe::Encoded> {
        self.probe
            .response_controls
            .ready()
            .iter()
            .enumerate()
            .find(|(_, response)| response.key == *key)
            .map(|(index, response)| probe::Encoded {
                data: response.data,
                position: probe::Position(index as u8),
            })
    }

    pub(in crate::conn) fn has_probe_output(&self) -> bool {
        self.probe
            .challenges
            .iter()
            .any(|item| item.control.is_none() || self.is_queued(item.control))
            || self.probe.response_controls.iter().any(|response| {
                response.path.is_some()
                    && (response.control.is_none() || self.is_queued(response.control))
            })
    }

    pub(in crate::conn) fn probe_paths(&self) -> impl Iterator<Item = path::Key> + '_ {
        self.probe
            .response_controls
            .iter()
            .filter_map(|response| {
                self.is_queued(response.control)
                    .then_some(response.path)
                    .flatten()
            })
            .chain(
                self.probe
                    .challenges
                    .iter()
                    .filter_map(|item| self.is_queued(item.control).then_some(item.path).flatten()),
            )
    }

    pub(in crate::conn) fn has_path(&self, path: path::Key) -> bool {
        self.probe
            .challenges
            .iter()
            .any(|item| item.path == Some(path))
            || self.has_response(path)
    }

    pub(in crate::conn) fn has_response(&self, path: path::Key) -> bool {
        self.probe
            .response_controls
            .iter()
            .any(|response| response.path == Some(path))
    }
}
