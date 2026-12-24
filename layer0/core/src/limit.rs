use dope_sys::kernel;
use std::{error, fmt, num, path};

/// how many files this process may have, asked for once at its start
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct Table {
    /// descriptors that this process may have
    pub places: num::NonZeroU32,
    /// how many of `all` it got
    pub more: u32,
    /// how many it wanted beyond its need
    pub all: u32,
}

/// why there are not enough files
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refuse {
    Read(kernel::Error),
    Short { need: u32, limit: u32 },
}

impl fmt::Display for Refuse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read(cause) => cause.fmt(f),
            Self::Short { need, limit } => write!(
                f,
                "{need} are needed, this process may have {limit} (ulimit -n, LimitNOFILE=)"
            ),
        }
    }
}

impl error::Error for Refuse {}

impl Table {
    pub fn claim(need: u32, all: u32) -> Result<Self, Refuse> {
        use dope_sys::System;
        let base = need.saturating_add(1);
        let wanted = u64::from(base.saturating_add(all));
        let mut files = System::limit().map_err(Refuse::Read)?;
        let soft = files.rlim_cur;
        files.rlim_cur = wanted.min(files.rlim_max);
        let count = if soft < files.rlim_cur && System::raise(&files).is_ok() {
            files.rlim_cur
        } else {
            soft.min(wanted)
        };
        let limit = count as u32;
        match num::NonZeroU32::new(limit) {
            Some(places) if limit >= base => {
                System::widen(places).map_err(Refuse::Read)?;
                Ok(Self {
                    places,
                    more: limit - base,
                    all,
                })
            }
            _ => Err(Refuse::Short { need: base, limit }),
        }
    }
}

/// what this machine, or the group that this process is in, has of memory
pub enum Memory {}

impl Memory {
    pub fn current() -> Option<u64> {
        Self::probe::<false>("MemTotal:")
    }

    pub fn left() -> Option<u64> {
        Self::probe::<true>("MemAvailable:")
    }

    fn probe<const LEFT: bool>(key: &str) -> Option<u64> {
        use std::fs::{read, read_to_string};
        let total = read_to_string("/proc/meminfo").ok().and_then(|info| {
            let value = info.lines().find_map(|line| line.strip_prefix(key))?;
            value
                .strip_suffix("kB")?
                .trim()
                .parse::<u64>()
                .ok()?
                .checked_mul(1024)
        });
        let bound = read("/proc/self/cgroup").ok().and_then(|data| {
            use std::{ffi::OsStr, os::unix::ffi::OsStrExt as _};
            let group = data
                .split(|&b| b == b'\n')
                .find_map(|line| line.strip_prefix(b"0::/"))?;
            let group = path::Path::new(OsStr::from_bytes(group));
            Self::within::<LEFT>(path::Path::new("/sys/fs/cgroup"), group)
        });
        total.into_iter().chain(bound).min()
    }

    pub fn within<const LEFT: bool>(root: &path::Path, group: &path::Path) -> Option<u64> {
        let mut dir = path::PathBuf::with_capacity(
            root.as_os_str().len() + group.as_os_str().len() + "/memory.current/".len(),
        );
        dir.push(root);
        for part in group.components() {
            use std::path::Component;
            if let Component::Normal(name) = part {
                dir.push(name);
            }
        }
        let mut data = String::new();
        let mut least = None;
        loop {
            if let Some(bytes) = Self::level::<LEFT>(&mut dir, &mut data) {
                least = Some(least.map_or(bytes, |n: u64| n.min(bytes)));
            }
            if dir == root || !dir.pop() {
                return least;
            }
        }
    }

    fn level<const LEFT: bool>(dir: &mut path::PathBuf, data: &mut String) -> Option<u64> {
        // above `memory.high` the kernel slows the process down without end
        let mut bound = |name| load(dir, name, data)?.trim().parse::<u64>().ok();
        let bounds = [bound("memory.max"), bound("memory.high")];
        let max = bounds.into_iter().flatten().min()?;
        if !LEFT {
            return Some(max);
        }
        let mut used: u64 = load(dir, "memory.current", data)?.trim().parse().ok()?;
        if used > max - max.div_ceil(4)
            && let Some(stat) = load(dir, "memory.stat", data)
        {
            for line in stat.lines() {
                if let Some(("active_file" | "inactive_file", value)) = line.split_once(' ')
                    && let Ok(bytes) = value.parse::<u64>()
                {
                    used = used.saturating_sub(bytes);
                }
            }
        }
        Some(max.saturating_sub(used))
    }
}

fn load<'a>(dir: &mut path::PathBuf, name: &str, data: &'a mut String) -> Option<&'a str> {
    use std::{fs::File, io::Read as _};
    dir.push(name);
    let file = File::open(&*dir);
    dir.pop();
    data.clear();
    file.ok()?.read_to_string(data).ok()?;
    Some(data)
}
