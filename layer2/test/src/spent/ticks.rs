use std::io;

/// CPU time of this thread, in kernel ticks
pub struct Ticks(u64);

impl Ticks {
    pub fn now() -> io::Result<Self> {
        use std::fs::read_to_string;
        let stat = read_to_string("/proc/thread-self/stat")?;
        let fields = stat.rsplit(')').next().unwrap_or_default();
        let mut sum = 0;
        for ticks in fields.split_ascii_whitespace().skip(11).take(2) {
            use std::io::Error;
            sum += ticks.parse::<u64>().map_err(Error::other)?;
        }
        Ok(Self(sum))
    }

    pub fn since(&self) -> io::Result<u64> {
        Ok(Self::now()?.0 - self.0)
    }
}
