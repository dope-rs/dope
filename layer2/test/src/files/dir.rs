use std::{ops, path};

/// a directory removed with all its contents on drop
pub struct Dir(path::PathBuf);

impl Dir {
    #[track_caller]
    pub fn new(base: &str, tag: &str) -> Self {
        use std::{
            fs::create_dir_all,
            process::id,
            sync::atomic::{AtomicU32, Ordering},
        };
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let count = NEXT.fetch_add(1, Ordering::Relaxed);
        let home = path::Path::new(base).join(format!("{tag}-{}-{count}", id()));
        create_dir_all(&home).expect("directory");
        Self(home)
    }
}

impl ops::Deref for Dir {
    type Target = path::Path;

    fn deref(&self) -> &path::Path {
        &self.0
    }
}

impl AsRef<path::Path> for Dir {
    fn as_ref(&self) -> &path::Path {
        self
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        use std::{fs::remove_dir_all, thread::panicking};
        let gone = remove_dir_all(&self.0);
        assert!(gone.is_ok() || panicking(), "{:?}: {gone:?}", self.0);
    }
}
