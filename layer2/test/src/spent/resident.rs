use std::io;

/// anonymous resident memory of this process, in bytes
pub struct Resident(u64);

impl Resident {
    pub fn now() -> io::Result<Self> {
        use std::{fs::read_to_string, io::ErrorKind};
        let status = read_to_string("/proc/self/status")?;
        let line = status
            .lines()
            .find_map(|line| line.strip_prefix("RssAnon:"));
        let count = line.and_then(|line| line.split_ascii_whitespace().next());
        match count.map(str::parse::<u64>) {
            Some(Ok(count)) => Ok(Self(count * 1024)),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }

    /// growth since then
    pub fn since(&self) -> io::Result<u64> {
        Ok(Self::now()?.0.saturating_sub(self.0))
    }
}
