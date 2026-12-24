use crate::{desk, io};
use dope::wake;

#[must_use = "a note is asked with `ask`, without it nothing has been written"]
pub struct Note<'a, 'w, 'd, U: desk::Pool> {
    pub(super) desk: &'a mut desk::Desk<'d, U>,
    pub(super) idle: desk::Idle<'w, 'd, U>,
    pub(super) len: u32,
}

impl<'d, U: desk::Pool> Note<'_, '_, 'd, U> {
    pub fn space(&mut self) -> io::Space<'_, io::Apart> {
        io::Space::new(self.desk.asks.sheet.space(), &mut self.len)
    }

    pub fn more(self) -> Self {
        Self {
            idle: self.idle.more(),
            ..self
        }
    }

    pub fn ask(self, wake: wake::Wake<'d>, query: U::Query) {
        self.desk.put(self.idle, self.len, wake, query);
    }
}
