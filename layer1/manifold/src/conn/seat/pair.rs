use dope::queue;

pub(crate) struct Pair<'d> {
    pages: [queue::Pages<'d>; 2],
    send: bool,
}

impl<'d> Pair<'d> {
    pub(crate) fn new(rx: queue::Pages<'d>, tx: queue::Pages<'d>) -> Self {
        Self {
            pages: [rx, tx],
            send: false,
        }
    }
}

impl<'d> Iterator for Pair<'d> {
    type Item = queue::Page<'d>;

    fn next(&mut self) -> Option<Self::Item> {
        let page = self.pages[usize::from(self.send)].next()?;
        self.send = !self.send;
        Some(page)
    }
}
