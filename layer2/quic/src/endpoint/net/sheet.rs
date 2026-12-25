use crate::{app, endpoint::net};
use dope_manifold::post;

/// a datagram outside of an open connection, no longer than its budget
pub(in crate::endpoint) struct Sheet<'a, 'd, B> {
    right: post::Right<B>,
    page: net::Page<'d>,
    budget: &'a mut net::Budget,
    base: usize,
    end: usize,
}

impl<'a, 'd, B> Sheet<'a, 'd, B> {
    pub(in crate::endpoint) fn new<I: post::Post<'d, Turn = B>>(
        path: &impl app::Path,
        budget: &'a mut net::Budget,
        mail: &mut I,
    ) -> Result<Self, net::Block> {
        use crate::path::Width;
        let right = mail.right().or(Err(net::Block::Page))?;
        let Ok(mut page) = mail.blank() else {
            mail.back(right);
            return Err(net::Block::Page);
        };
        let head = path.head();
        page.get_mut()[..head.len()].copy_from_slice(head);
        let base = head.len();
        Ok(Self {
            right,
            page,
            base,
            end: base + budget.left().min(Width::LEAST.into()) as usize,
            budget,
        })
    }

    pub(in crate::endpoint) fn bytes(&mut self) -> &mut [u8] {
        &mut self.page.get_mut()[self.base..self.end]
    }

    pub(in crate::endpoint) fn send<I: post::Post<'d, Turn = B>>(
        self,
        size: usize,
        way: post::Way,
        mail: &mut I,
    ) {
        let mut page = self.page;
        if size == 0 {
            mail.back(self.right);
            return mail.free(page);
        }
        self.budget.spend(size);
        page.mark(0..self.base + size);
        let held = mail.send(self.right, page, way);
        mail.drop(held);
    }
}
