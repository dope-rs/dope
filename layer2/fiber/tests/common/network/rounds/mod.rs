use dope::core::io::transfer::Length as _;
use dope::manifold::network::wire::Spec;
use dope_fiber::net::read::Lease;
use o3::buffer::write::consume::{self, Consume as _};

pub mod client;

pub trait CopyTo {
    fn try_copy_to(&mut self, output: &mut Vec<u8>, limit: usize) -> Result<(), consume::Error>;
}

impl<'w, 'd: 'w, W: Spec + 'w> CopyTo for Lease<'_, 'w, 'd, W> {
    fn try_copy_to(&mut self, output: &mut Vec<u8>, limit: usize) -> Result<(), consume::Error> {
        while output.len() < limit && !self.is_empty() {
            let chunk = self.as_ref();
            let amount = chunk.len().min(limit - output.len());
            output.extend_from_slice(&chunk[..amount]);
            self.try_consume(amount)?;
        }
        Ok(())
    }
}
