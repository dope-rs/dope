use crate::{error, tls::Cursor};
use o3::buffer::write;
use std::{borrow::Borrow, io};

pub mod sealed;

struct Writer<'a, T, C>(write::raw::Spare<'a, 0, T, C>);

impl<T, C: Borrow<u32>> Writer<'_, T, C> {
    fn fill<Data>(
        &mut self,
        conn: &mut rustls::ConnectionCommon<Data>,
    ) -> Result<(), error::Error> {
        loop {
            match conn.write_tls(self) {
                Ok(0) => return Err(error::Error::InvalidBufferProgress),
                Ok(_) if !conn.wants_write() || self.0.remaining() == 0 => return Ok(()),
                Ok(_) => {}
                Err(cause) => return Err(error::Error::Io(cause)),
            }
        }
    }
}

impl<T, C: Borrow<u32>> io::Write for Writer<'_, T, C> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        Ok(self.0.write(bytes))
    }
    fn write_vectored(&mut self, chunks: &[io::IoSlice<'_>]) -> io::Result<usize> {
        let start = self.0.len();
        for bytes in chunks {
            if self.0.write(bytes) != bytes.len() {
                break;
            }
        }
        Ok(self.0.len() - start)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn refill<Data>(
    conn: &mut rustls::ConnectionCommon<Data>,
    out: &mut Cursor<'_>,
) -> Result<(), error::Error> {
    let mut writer = Writer(out.replace());
    let result = writer.fill(conn);
    writer.0.commit_slice();
    result
}

pub(super) fn drain<Data>(
    conn: &mut rustls::ConnectionCommon<Data>,
    out: &mut Cursor<'_>,
    pending: bool,
) -> Result<(), error::Error> {
    if !pending {
        return Ok(());
    }
    let mut output = Writer(out.spare());
    if output.0.remaining() == 0 {
        return Ok(());
    }
    let result = output.fill(conn);
    write::Commit::commit(output.0);
    result
}
