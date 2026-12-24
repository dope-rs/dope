use dope::queue;

/// how many messages a turn may still begin
pub struct Units(u32);

impl Units {
    pub const fn new(units: u32) -> Self {
        Self(units)
    }

    pub fn spend(&mut self) -> Result<(), queue::Full> {
        self.0 = self.0.checked_sub(1).ok_or(queue::Full)?;
        Ok(())
    }
}
