use std::{fs, ops, path};

/// a directory of this run alone, removed with all its contents on drop
pub struct Dir {
    home: path::PathBuf,
    /// a file beside it, locked until this run ends in whatever way
    mark: path::PathBuf,
    _own: fs::File,
}

impl Dir {
    #[track_caller]
    pub fn new(base: &str, tag: &str) -> Self {
        use std::{
            fs::{create_dir, create_dir_all, rename},
            process::id,
            sync::atomic::{AtomicU32, Ordering},
        };
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let count = NEXT.fetch_add(1, Ordering::Relaxed);
        let base = path::Path::new(base);
        create_dir_all(base).expect("directory");
        Self::sweep(base, tag);
        let name = format!("{tag}.{}.{count}", id());
        // nobody finds the mark before it is locked
        let early = base.join(format!("{name}.new"));
        let _own = fs::File::create(&early).expect("mark");
        _own.lock().expect("mark");
        let mark = base.join(format!("{name}.run"));
        rename(early, &mark).expect("mark");
        let home = base.join(name);
        create_dir(&home).expect("directory");
        Self { home, mark, _own }
    }

    /// whether `new` gives a mark such a name
    fn is_mark(name: &str, tag: &str) -> bool {
        name.strip_prefix(tag)
            .and_then(|rest| {
                rest.strip_prefix('.')?
                    .strip_suffix(".run")?
                    .split_once('.')
            })
            .is_some_and(|(id, count)| id.parse::<u32>().is_ok() && count.parse::<u32>().is_ok())
    }

    /// removes what runs have left that were killed or had it in a static
    fn sweep(base: &path::Path, tag: &str) {
        use std::fs::read_dir;
        for entry in read_dir(base).into_iter().flatten().flatten() {
            let (name, mark) = (entry.file_name(), entry.path());
            if name.to_str().is_some_and(|name| Self::is_mark(name, tag))
                && let Ok(own) = fs::File::open(&mark)
                && own.try_lock().is_ok()
            {
                let _ = fs::remove_dir_all(mark.with_extension(""));
                let _ = fs::remove_file(mark);
            }
        }
    }
}

impl ops::Deref for Dir {
    type Target = path::Path;

    fn deref(&self) -> &path::Path {
        &self.home
    }
}

impl AsRef<path::Path> for Dir {
    fn as_ref(&self) -> &path::Path {
        self
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        use std::thread::panicking;
        let gone = fs::remove_dir_all(&self.home);
        let _ = fs::remove_file(&self.mark);
        assert!(gone.is_ok() || panicking(), "{:?}: {gone:?}", self.home);
    }
}
