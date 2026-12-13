use crate::errors::detail;
use o3::mem;
use std::ops;

use o3::buffer::{
    self,
    bytes::bounded,
    resident,
    storage::{self, provided},
};

use crate::stream::{Projection, RecvBuffer};

pub(crate) trait Retain<'d> {
    fn try_get<const ADAPTIVE: bool>(
        &self,
        range: ops::Range<usize>,
    ) -> Result<Projection<RecvBuffer<'d, ADAPTIVE>>, detail::Retention>;
}

impl<'d, L: provided::raw::Layout> Retain<'d>
    for storage::Shared<Option<mem::raw::Owner<provided::raw::Registration<'d, L>>>>
where
    storage::Shared<resident::State<'d>>:
        From<storage::Shared<Option<mem::raw::Owner<provided::raw::Registration<'d, L>>>>>,
{
    fn try_get<const ADAPTIVE: bool>(
        &self,
        range: ops::Range<usize>,
    ) -> Result<Projection<RecvBuffer<'d, ADAPTIVE>>, detail::Retention> {
        let view = buffer::View::new(self)
            .try_get(range)
            .map_err(detail::Retention::Range)?;
        let bytes = view.try_retain().map_err(detail::Retention::Retain)?;
        Ok(Projection(RecvBuffer::retained(bytes.into())))
    }
}

impl<'d, L: provided::raw::Layout> Retain<'d>
    for bounded::Value<storage::Shared<Option<mem::raw::Owner<provided::raw::Registration<'d, L>>>>>
where
    storage::Shared<resident::State<'d>>:
        From<storage::Shared<Option<mem::raw::Owner<provided::raw::Registration<'d, L>>>>>,
{
    fn try_get<const ADAPTIVE: bool>(
        &self,
        range: ops::Range<usize>,
    ) -> Result<Projection<RecvBuffer<'d, ADAPTIVE>>, detail::Retention> {
        let view = buffer::View::new(self)
            .try_get(range)
            .map_err(detail::Retention::Range)?;
        let bytes = view.try_retain().map_err(detail::Retention::Retain)?;
        Ok(Projection(RecvBuffer::retained(bytes.into_inner().into())))
    }
}
