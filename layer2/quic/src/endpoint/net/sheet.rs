use crate::{app, endpoint::net};
use dope_manifold::post;

/// a handshake datagram being written
pub(super) struct Sheet<'d, B> {
    right: post::Right<B>,
    page: net::Page<'d>,
    base: usize,
    end: usize,
}

impl<'d, B> Sheet<'d, B> {
    pub(super) fn new<P: app::Path, I: post::Post<'d, Brand = B>>(
        road: &net::Road<'_, P>,
        io: &mut I,
    ) -> Result<Self, net::Block> {
        use crate::path::Width;
        let right = io.right().or(Err(net::Block::Page))?;
        let Ok(mut page) = io.blank() else {
            io.back(right);
            return Err(net::Block::Page);
        };
        let head = road.path.head();
        page.get_mut()[..head.len()].copy_from_slice(head);
        Ok(Self {
            right,
            page,
            base: head.len(),
            end: head.len() + road.budget.left().min(Width::LEAST.into()) as usize,
        })
    }

    pub(super) fn bytes(&mut self) -> &mut [u8] {
        &mut self.page.get_mut()[self.base..self.end]
    }

    pub(super) fn send<I: post::Post<'d, Brand = B>>(
        self,
        size: usize,
        (budget, way): (&mut net::Budget, post::Way),
        io: &mut I,
    ) {
        let mut page = self.page;
        if size == 0 {
            io.back(self.right);
            return io.free(page);
        }
        budget.spend(size);
        page.mark(0..self.base + size);
        let held = io.send(self.right, page, way);
        io.drop(held);
    }
}
