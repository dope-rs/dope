use dope_manifold::io;

pub struct Lent<'t> {
    pub input: io::Input<'t>,
    pub space: io::Space<'t, io::Apart>,
    pub ended: bool,
    pub(crate) step: io::Step,
}

impl Lent<'_> {
    pub fn lend<'l>(&mut self, count: usize, loan: crate::Loan<'l>) -> Option<&'l mut [u8]> {
        use crate::sealed::loan::take;
        take(&mut self.input, count, loan)
    }

    pub fn read(&mut self) {
        if self.step == io::Step::Wait {
            self.step = io::Step::Read;
        }
    }

    pub fn write(&mut self) {
        use dope_manifold::io::Why;
        self.step = io::Step::Again(Why::Room);
    }

    pub fn stall(&mut self, stall: io::Stall<io::Apart>) {
        self.step = io::Step::Again(stall.why());
    }
}
