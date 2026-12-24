use std::io;

/// tells the process that this worker is ready
#[must_use = "the process is ready when every worker has told"]
pub struct Ready<'run>(&'run io::PipeWriter);

impl<'run> Ready<'run> {
    pub(crate) const fn new(life: &'run io::PipeWriter) -> Self {
        Self(life)
    }

    pub fn tell(mut self) -> io::Result<()> {
        use std::io::Write as _;
        self.0.write_all(&[0])
    }
}
