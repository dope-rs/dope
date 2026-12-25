use dope_sys::kernel;
use std::{error, fmt, fs, num, path};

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

/// what one worker may let strangers fill, cut once from the memory that this process has
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Purse {
    pub house: House,
    /// connections that may stand before all doors together
    pub line: num::NonZeroU32,
    /// connections that have ended before their peers took all
    pub tails: u32,
    /// receive windows that the kernel is given
    pub windows: u32,
    /// bytes to lend beyond all that
    pub pool: u64,
    /// workers that share the memory of this process
    pub workers: num::NonZeroU32,
}

/// who may come in, and who may be at work at the same time
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct House {
    /// connections that are let in, if all come by the cheapest door
    pub rows: u32,
    /// of them with a turn or an answer under way when it is full; as many as `rows`: there is a seat for each
    pub seats: u32,
    /// bytes for both
    pub size: u64,
    /// what rows take of them at the most
    pub most: u64,
    /// one row that came in by the dearest door
    pub row: u32,
    /// one seat
    pub seat: u32,
}

/// what a connection of a kind takes of ours, and when
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Need {
    /// from the accept to its end: by the cheapest door, and by the dearest
    pub rest: [u32; 2],
    /// beyond that from the first turn of a question until the kernel holds nothing of its answer
    pub work: u32,
    /// one receive window, and what stands for it in the answers of a pass
    pub window: u32,
}

impl House {
    /// a socket, its file and its requests
    const SOCKET: u64 = 4 << 10;
    /// received and not read, of a peer who breaks the window of `option::Set::serve`: one piece more
    pub const COME: u64 = 24 << 10;
    /// sent and not taken: one whole send of 16 KiB out of the smallest buffer
    pub const GONE: u64 = 24 << 10;
    /// one stands before the doors for so many who may come in, and one among the tails for so many who sit
    const LINE: u64 = 8;
    /// one that is accepted, or stands before a door
    const PLACE: u64 = Self::SOCKET + Self::COME;
    /// somebody always sits: so much of the house is never a row's
    const SIT: u64 = 8;

    /// what a connection takes from its accept to its end, `rest` of it ours
    pub const fn row(rest: u32) -> u32 {
        Self::PLACE as u32 + rest
    }

    /// what it takes beyond that while it works, `work` of it ours
    pub const fn seat(work: u32) -> u32 {
        let tail = Self::SOCKET + Self::GONE;
        (Self::GONE + tail / Self::LINE) as u32 + work
    }

    const fn cut(size: u64, wanted: u32, need: Need) -> Self {
        let [least, row] = [Self::row(need.rest[0]), Self::row(need.rest[1])];
        let seat = Self::seat(need.work);
        let all = wanted as u64 * row as u64;
        let whole = all + wanted as u64 * seat as u64;
        if whole <= size {
            return Self {
                rows: wanted,
                seats: wanted,
                size: whole,
                most: all,
                row,
                seat,
            };
        }
        // a window has a seat, and so has a bell
        let (part, two) = (size / Self::SIT, 2 * seat as u64);
        let most = size.saturating_sub(if part < two { two } else { part });
        let rows = most / least as u64;
        let taken = if all < most { all } else { most };
        Self {
            rows: if rows < wanted as u64 {
                rows as u32
            } else {
                wanted
            },
            seats: ((size - taken) / seat as u64) as u32,
            size,
            most,
            row,
            seat,
        }
    }
}

impl Purse {
    /// the program's own part of the memory: one of so many
    const OWN: u64 = 8;
    /// the two queues of a worker
    const RING: u64 = 512 << 10;
    const WINDOWS: u64 = 256;
    /// at least so many stand in the line, if a 64th of the memory holds them: who finds no place asks a second later
    const LEAST: u64 = 64;

    /// cuts what this process has of memory, or what is left of that if it is less, for a server with so many `doors`
    pub fn claim(
        workers: num::NonZeroU32,
        wanted: num::NonZeroU32,
        doors: num::NonZeroU32,
        need: Need,
    ) -> Self {
        let size = Memory::current().into_iter().chain(Memory::left()).min();
        // a system that does not say what it has
        let size = size.unwrap_or(1 << 40);
        let cut = Self::cut(size, workers, wanted, need);
        let most = fs::read_to_string("/proc/sys/net/core/somaxconn").ok();
        // one that does not say how many it lets stand gives what it is asked for
        let most = most.and_then(|text| text.trim().parse().ok());
        most.map_or(cut, |most| cut.doors(doors, most))
    }

    /// the kernel lets `most` stand before each door, and nobody pays for more
    #[must_use]
    pub const fn doors(self, doors: num::NonZeroU32, most: u32) -> Self {
        let line = match num::NonZeroU32::new(doors.get().saturating_mul(most)) {
            Some(line) if line.get() < self.line.get() => line,
            _ => return self,
        };
        let less = (self.line.get() - line.get()) as u64;
        Self {
            line,
            pool: self.pool + less * House::PLACE,
            ..self
        }
    }

    /// `wanted`: connections of a worker, if there is memory for so many
    pub const fn cut(
        size: u64,
        workers: num::NonZeroU32,
        wanted: num::NonZeroU32,
        need: Need,
    ) -> Self {
        let own = (size - size / Self::OWN) / workers.get() as u64;
        let own = own.saturating_sub(Self::RING);
        // the rooms of a pass come first, half of the rest is the guests'
        let windows = match (own / 8 / need.window as u64).checked_ilog2() {
            Some(bits) if 1 << bits < Self::WINDOWS => 1 << bits,
            Some(_) => Self::WINDOWS,
            None => 1,
        };
        let own = own.saturating_sub(windows * need.window as u64);
        let house = House::cut(own / 2, wanted.get(), need);
        let least = own / 64 / House::PLACE;
        let least = if least < Self::LEAST {
            least
        } else {
            Self::LEAST
        };
        let part = (house.rows as u64).div_ceil(House::LINE);
        let line = if part < least { least } else { part };
        Self {
            house,
            line: match num::NonZeroU32::new(line as u32) {
                Some(line) => line,
                None => num::NonZeroU32::MIN,
            },
            tails: house.seats.div_ceil(House::LINE as u32),
            windows: windows as u32,
            // who stands before a door has no row yet that pays for him
            pool: (own - house.size).saturating_sub(line * House::PLACE),
            workers,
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

    /// closed connections of this machine that still hold what their peers have not taken
    pub fn orphans() -> Option<u32> {
        let info = fs::read_to_string("/proc/net/sockstat").ok()?;
        let line = info.lines().find_map(|line| line.strip_prefix("TCP:"))?;
        let mut words = line.split_ascii_whitespace();
        words.find(|word| *word == "orphan")?;
        words.next()?.parse().ok()
    }

    fn probe<const LEFT: bool>(key: &str) -> Option<u64> {
        use std::fs::read;
        let total = fs::read_to_string("/proc/meminfo").ok().and_then(|info| {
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
