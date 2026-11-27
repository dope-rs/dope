use crate::errors::detail;
use std::ops;

use o3::buffer::{
    self, Complete as _,
    bytes::bounded,
    resident,
    storage::{self, provided},
};

use crate::stream;

pub trait Retain<'d> {
    fn try_get<const ADAPTIVE: bool>(
        &self,
        range: ops::Range<usize>,
    ) -> Result<stream::RecvBuffer<'d, ADAPTIVE>, detail::Retention>;
}

impl<'d, L: provided::Layout> Retain<'d> for storage::Shared<Option<provided::Account<'d, L>>>
where
    resident::Shared<'d>: From<storage::Shared<Option<provided::Account<'d, L>>>>,
{
    fn try_get<const ADAPTIVE: bool>(
        &self,
        range: ops::Range<usize>,
    ) -> Result<stream::RecvBuffer<'d, ADAPTIVE>, detail::Retention> {
        let view = buffer::View::new(self)
            .try_get(range)
            .map_err(detail::Retention::Range)?;
        let bytes = view.try_retain().map_err(detail::Retention::Retain)?;
        Ok(stream::RecvBuffer::retained(bytes.into()))
    }
}

impl<'d, L: provided::Layout> Retain<'d>
    for bounded::Value<storage::Shared<Option<provided::Account<'d, L>>>>
where
    resident::Shared<'d>: From<storage::Shared<Option<provided::Account<'d, L>>>>,
{
    fn try_get<const ADAPTIVE: bool>(
        &self,
        range: ops::Range<usize>,
    ) -> Result<stream::RecvBuffer<'d, ADAPTIVE>, detail::Retention> {
        let view = self
            .view()
            .try_get(range)
            .map_err(detail::Retention::Range)?;
        let bytes = view.try_retain().map_err(detail::Retention::Retain)?;
        Ok(stream::RecvBuffer::retained(bytes.into_inner().into()))
    }
}
