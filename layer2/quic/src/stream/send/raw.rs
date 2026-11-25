use crate::stream::send;
use o3::{buffer::{self, storage::inline}, depot::capacity};

/// # Safety
/// Demand matches unchanged `into_parts` owners' wire/resident bytes; discarded empty buffers count zero.
/// Nonempty buffers need one segment/node; chains need their exact segment count and one node.
/// Shared access preserves these owners and counts until consumption.
pub unsafe trait Batch<O: buffer::raw::Segment>: Sized {
    fn demand(&self) -> Result<send::Demand, send::Overflow>;
    fn into_parts(self) -> send::Parts<O>;
}

unsafe impl<O: buffer::raw::Segment> Batch<O> for send::Buffer<O> {
    fn demand(&self) -> Result<send::Demand, send::Overflow> {
        Ok(send::Demand::buffer(self))
    }

    fn into_parts(self) -> send::Parts<O> {
        send::Parts::new(self, None, send::Boundary::More)
    }
}

unsafe impl<O: buffer::raw::Segment> Batch<O> for send::Parts<O> {
    fn demand(&self) -> Result<send::Demand, send::Overflow> {
        let first = send::Demand::buffer(&self.first);
        let tail = match &self.tail {
            None => send::Demand::default(),
            Some(send::Tail::Buffer(buffer)) => send::Demand::buffer(buffer),
            Some(send::Tail::Chain(chain)) => send::Demand::new(
                chain.len().get(),
                chain.as_chain().resident(),
                chain.as_chain().count().into_raw() as usize,
                capacity::Count::new(1),
            ),
        };
        first.try_add(tail)
    }

    fn into_parts(self) -> send::Parts<O> {
        self
    }
}

// SAFETY: this exact inline owner has no resident allocation and yields one
// node only when nonempty. Shared access cannot alter its admitted bytes.
unsafe impl<O: buffer::raw::Segment> Batch<O> for inline::Bytes {
    fn demand(&self) -> Result<send::Demand, send::Overflow> {
        let nodes = u32::from(!self.is_empty());
        Ok(send::Demand::new(self.len(), 0, nodes as usize, capacity::Count::new(nodes)))
    }

    fn into_parts(self) -> send::Parts<O> {
        send::Parts::new(send::Buffer::Inline(self), None, send::Boundary::More)
    }
}
