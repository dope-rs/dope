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
    pub(super) fn new<P: app::Path, I: post::Post<'d, Turn = B>>(
        road: &net::Road<'_, P>,
        mail: &mut I,
    ) -> Result<Self, net::Block> {
        use crate::path::Width;
        let right = mail.right().or(Err(net::Block::Page))?;
        let Ok(mut page) = mail.blank() else {
            mail.back(right);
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

    pub(super) fn send<I: post::Post<'d, Turn = B>>(
        self,
        size: usize,
        (budget, way): (&mut net::Budget, post::Way),
        mail: &mut I,
    ) {
        let mut page = self.page;
        if size == 0 {
            mail.back(self.right);
            return mail.free(page);
        }
        budget.spend(size);
        page.mark(0..self.base + size);
        let held = mail.send(self.right, page, way);
        mail.drop(held);
    }
}
