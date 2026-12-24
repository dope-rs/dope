use crate::wire;
use dope_manifold::desk;

pub(crate) struct Talk<'d, P> {
    asked: Vec<(desk::Tag<'d, crate::Lookup<P>>, wire::Question)>,
}

impl<'d, P> Talk<'d, P> {
    pub(crate) const BLANK: Self = Self { asked: Vec::new() };

    pub(crate) fn is_over(&self) -> bool {
        self.asked.is_empty()
    }

    pub(crate) fn ask(&mut self, order: (desk::Tag<'d, crate::Lookup<P>>, wire::Question)) {
        self.asked.push(order);
    }

    pub(crate) fn hear(
        &mut self,
        desk: &mut desk::Desk<'d, crate::Lookup<P>>,
        message: &[u8],
    ) -> Result<(), wire::Flaw> {
        use crate::wire::{Half, Reader, Why};
        let start = Reader { message, at: 0 };
        let mut reader = start;
        let [high, low] = reader.take()?;
        let at = self
            .asked
            .iter()
            .position(|order| (high, low) == (0, order.0.number()))
            .ok_or(start.flaw(Why::Id))?;
        let (tag, question) = self.asked.swap_remove(at);
        match Half::parse(reader, &question) {
            Ok(half) => tag.done(desk, half),
            Err(fault) => tag.fail(desk, fault),
        }
        Ok(())
    }
}
