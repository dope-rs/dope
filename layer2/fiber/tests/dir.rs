//! files by their names below a folder

use dope::native;
use dope_fiber::{Service as _, file::pipe};
use std::{os::unix, path};

const PAGE: usize = 64 << 10;

fn text(size: usize) -> Vec<u8> {
    (0..size).map(|at| (at ^ (at >> 9)) as u8).collect()
}

fn mode(path: &path::Path) -> u32 {
    use std::os::unix::fs::PermissionsExt as _;
    let facts = std::fs::metadata(path).expect("a file");
    facts.permissions().mode() & 0o7777
}

fn names(home: &path::Path) -> Vec<String> {
    use std::{
        fs::{DirEntry, read_dir},
        io,
    };
    let rows = read_dir(home).expect("a folder");
    let name = |row: io::Result<DirEntry>| {
        let name = row.expect("a name").file_name();
        name.into_string().expect("letters")
    };
    let mut names: Vec<_> = rows.map(name).collect();
    names.sort();
    names
}

#[track_caller]
fn is(
    done: Result<impl Sized, dope_fiber::file::Fault>,
    want: impl Fn(dope_sys::file::Open) -> bool,
) {
    match done.err() {
        Some(dope_fiber::file::Fault::File(cause)) if want(cause) => {}
        other => panic!("{other:?}"),
    }
}

/// a folder of its own for a test, and its path
fn home(name: &str) -> (dope_test::Dir, path::PathBuf) {
    let home = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), name);
    let root = home.to_path_buf();
    (home, root)
}

struct Whole(dope_test::Dir);

#[dope_fiber::service]
impl Whole {
    async fn serve(&mut self, home: dope_fiber::file::Dir) -> Result<(), dope_fiber::file::Fault> {
        use std::{
            fs::{Permissions, set_permissions},
            os::unix::fs::PermissionsExt as _,
        };
        for size in [0, 1, PAGE, PAGE + 1, 3 * PAGE + 7] {
            let text = text(size);
            home.write("book", &text).await?;
            assert!(home.read("book", size).await? == text, "{size}");
            assert!(std::fs::read(self.0.join("book")).expect("a file") == text);
        }
        assert_eq!(
            home.read("book", 3 * PAGE).await,
            Err(dope_fiber::file::Fault::Long)
        );
        assert_eq!(mode(&self.0.join("book")), 0o600, "its owner's alone");
        assert_eq!(names(&self.0), ["book"], "nothing else is left");

        let old = Permissions::from_mode(0o640);
        set_permissions(self.0.join("book"), old).expect("a mode");
        home.write("book", b"new").await?;
        assert_eq!(mode(&self.0.join("book")), 0o640, "it keeps its mode");

        let taken = home.create("book", b"late").await;
        is(taken, |cause| {
            matches!(cause, dope_sys::file::Open::Exists(_))
        });
        assert_eq!(home.read("book", 9).await?, b"new");
        home.create("free", b"first").await?;
        assert_eq!(home.read("free", 9).await?, b"first");
        assert_eq!(names(&self.0), ["book", "free"]);

        // a folder is not replaced by a file, and nothing is left of the try
        home.make("room").await?;
        is(home.write("room", b"no").await, |_any| true);
        assert_eq!(names(&self.0), ["book", "free", "room"]);
        let none = home.read("none", 9).await;
        is(none, |cause| {
            matches!(cause, dope_sys::file::Open::Missing(_))
        });
        Ok(())
    }
}

#[test]
fn whole() {
    let (home, root) = home("whole");
    let end = Whole(home).run::<native::Engine, dope_test::Told, 1>(&root);
    assert_eq!(end.expect("a worker"), Ok(()));
}

struct Lead(dope_test::Dir);

#[dope_fiber::service]
impl Lead {
    async fn serve(&mut self, home: dope_fiber::file::Dir) -> Result<(), dope_fiber::file::Fault> {
        use std::fs::remove_file;
        let out = self.0.join("..").join("secret-of-lead");
        std::fs::write(&out, b"secret").expect("a file above");
        std::fs::create_dir(self.0.join("room")).expect("a folder");
        std::fs::write(self.0.join("room/here"), b"here").expect("a file");
        for (to, name) in [("..", "up"), ("room", "near"), ("room/here", "one")] {
            unix::fs::symlink(to, self.0.join(name)).expect("a link");
        }
        for name in [
            "..",
            ".",
            "",
            "/etc/passwd",
            "../secret-of-lead",
            "room/../../secret-of-lead",
        ] {
            for end in [
                home.read(name, 99).await.err(),
                home.write(name, b"mine").await.err(),
                home.append(name).await.err(),
                home.facts(name).await.err(),
                home.remove(name).await.err(),
                home.rename("room/here", name).await.err(),
                home.within(name).await.err(),
                home.make(name).await.err(),
            ] {
                assert!(
                    matches!(end, Some(dope_fiber::file::Fault::Name(_))),
                    "{name:?}: {end:?}"
                );
            }
        }
        // a link on the way is not followed, whatever is asked
        for name in ["up/secret-of-lead", "near/here"] {
            is(home.read(name, 99).await, |_any| true);
            is(home.write(name, b"mine").await, |_any| true);
            is(home.create(name, b"mine").await, |_any| true);
            is(home.append(name).await, |_any| true);
            is(home.edit(name).await, |_any| true);
            is(home.facts(name).await, |_any| true);
            is(home.remove(name).await, |_any| true);
            is(home.rename("room/here", name).await, |_any| true);
            is(home.make(name).await, |_any| true);
        }
        is(home.open("one").await, |cause| {
            matches!(cause, dope_sys::file::Open::Loop(_))
        });
        assert_eq!(home.facts("one").await?.kind, dope_sys::file::Kind::Link);
        // where links are allowed, they still do not lead out
        let file = home.follow("near/here").await?;
        assert_eq!(file.read(1, 2).await?, b"er");
        assert_eq!(home.follow("one").await?.read(0, 9).await?, b"here");
        is(home.follow("up/secret-of-lead").await, |_any| true);
        assert_eq!(std::fs::read(&out).expect("above"), b"secret");
        // a link under the name itself is replaced, and what it led to stays
        home.write("one", b"file").await?;
        assert_eq!(home.facts("one").await?.kind, dope_sys::file::Kind::File);
        assert_eq!(home.read("room/here", 9).await?, b"here");
        remove_file(&out).expect("clean");

        let room = home.within("room").await?;
        room.write("deep", b"deep").await?;
        assert_eq!(home.read("room/deep", 9).await?, b"deep");
        home.rename("room/deep", "high").await?;
        assert_eq!(home.read("high", 9).await?, b"deep");
        is(room.read("deep", 9).await, |cause| {
            matches!(cause, dope_sys::file::Open::Missing(_))
        });
        room.remove("here").await?;
        assert_eq!(names(&self.0.join("room")), [""; 0]);
        Ok(())
    }
}

#[test]
fn lead() {
    let (home, root) = home("lead");
    let end = Lead(home).run::<native::Engine, dope_test::Told, 1>(&root);
    assert_eq!(end.expect("a worker"), Ok(()));
}

struct Pieces(dope_test::Dir);

#[dope_fiber::service]
impl Pieces {
    async fn serve(&mut self, home: dope_fiber::file::Dir) -> Result<(), pipe::Cut> {
        use dope_fiber::Op;
        let text = text(3 * PAGE + 7);
        // small ones and large ones, and what was given up goes on
        let mut out = home.stage("book").await?;
        for part in text[..2 * PAGE].chunks(1000) {
            out.send(part).await?;
        }
        let half = out.send(&text[2 * PAGE..]);
        assert!(Op::now_or_never(half).await.is_none());
        assert!(!self.0.join("book").exists(), "nobody sees it yet");
        out.finish().await?;
        assert!(home.read("book", 1 << 20).await? == text);

        // two at once under one name: the first one has it
        let (mut one, mut two) = (home.fresh("free").await?, home.fresh("free").await?);
        one.send(b"one").await?;
        two.send(b"two").await?;
        one.finish().await?;
        let late = two.finish().await;
        assert!(
            matches!(
                late,
                Err(pipe::Cut::File(dope_fiber::file::Fault::File(
                    dope_sys::file::Open::Exists(_)
                )))
            ),
            "{late:?}"
        );
        assert_eq!(home.read("free", 9).await?, b"one");

        // dropped it was never there
        let mut gone = home.stage("book").await?;
        gone.send(text.clone()).await?;
        drop(gone);
        assert!(home.read("book", 1 << 20).await? == text);
        assert_eq!(names(&self.0), ["book", "free"]);

        // from a file into a file, page by page
        let (mut come, mut out) = (home.come("book").await?, home.stage("copy").await?);
        while let Some(bytes) = come.read().await? {
            out.send(bytes).await?;
        }
        assert_eq!(come.read().await?, None, "the end stays the end");
        out.finish().await?;
        assert!(home.read("copy", 1 << 20).await? == text);

        // a part of it, and one that ends sooner than was asked for
        let file = home.open("book").await?;
        for (from, to) in [(10, 20), (PAGE - 1, PAGE + 1), (7, 7), (3 * PAGE, 9 * PAGE)] {
            let mut part = file.come(from as u64..to as u64);
            let heard = all(&mut part).await?;
            assert!(heard == text[from..to.min(text.len())], "{from}..{to}");
        }
        assert_eq!(file.read(text.len() as u64, 9).await?, b"");
        Ok(())
    }
}

#[dope_fiber::fiber]
async fn all(come: &mut pipe::Come) -> Result<Vec<u8>, pipe::Cut> {
    let mut all = Vec::new();
    while let Some(bytes) = come.read().await? {
        all.extend_from_slice(&bytes);
    }
    Ok(all)
}

#[test]
fn pieces() {
    let (home, root) = home("pieces");
    let end = Pieces(home).run::<native::Engine, dope_test::Told, 1>(&root);
    assert_eq!(end.expect("a worker"), Ok(()));
}

struct Grows(dope_test::Dir);

#[dope_fiber::service]
impl Grows {
    async fn serve(&mut self, home: dope_fiber::file::Dir) -> Result<(), dope_fiber::file::Fault> {
        use std::{fs::File, io::Write as _};
        home.make("logs").await?;
        let (mut one, mut two) = (
            home.append("logs/day").await?,
            home.append("logs/day").await?,
        );
        for at in 0..50 {
            one.send(format!("one {at}\n").into_bytes()).await?;
            two.send(format!("two {at}\n").into_bytes()).await?;
        }
        one.sync().await?;
        two.sync().await?;
        // behind what another program has written
        let day = self.0.join("logs/day");
        let mut more = File::options().append(true).open(&day).expect("a file");
        more.write_all(b"other\n").expect("a line");
        one.send(b"last\n").await?;
        one.sync().await?;
        let text = String::from_utf8(home.read("logs/day", 1 << 16).await?).expect("text");
        let lines: Vec<_> = text.lines().collect();
        assert_eq!(lines.len(), 102);
        for (at, pair) in lines[..100].chunks(2).enumerate() {
            assert_eq!(pair, [format!("one {at}"), format!("two {at}")]);
        }
        assert_eq!(lines[100..], ["other", "last"]);
        assert_eq!(mode(&day), 0o600);

        let table = home.edit("logs/table").await?;
        table.write(PAGE as u64 - 2, b"over the edge").await?;
        table.write(0, [1, 2, 3]).await?;
        table.write(1, vec![9; PAGE + 9]).await?;
        table.sync().await?;
        let mut want = [[1; 1].to_vec(), vec![9; PAGE + 9]].concat();
        want.extend_from_slice(b"e");
        assert!(table.file.read(0, u32::MAX).await? == &want[..PAGE]);
        assert!(home.read("logs/table", 1 << 20).await? == want);
        Ok(())
    }
}

#[test]
fn grows() {
    let (home, root) = home("grows");
    let end = Grows(home).run::<native::Engine, dope_test::Told, 1>(&root);
    assert_eq!(end.expect("a worker"), Ok(()));
}

struct Looks(dope_test::Dir);

#[dope_fiber::service]
impl Looks {
    async fn serve(&mut self, home: dope_fiber::file::Dir) -> Result<(), dope_fiber::file::Fault> {
        use dope_fiber::{file::Entry, several::Either};
        use std::{
            ffi::OsStr,
            os::unix::{ffi::OsStrExt as _, fs::MetadataExt as _, net::UnixListener},
        };
        assert_eq!(home.list(0).await?, []);
        std::fs::write(self.0.join("file"), b"12345").expect("a file");
        std::fs::create_dir(self.0.join("room")).expect("a folder");
        unix::fs::symlink("nowhere", self.0.join("link")).expect("a link");
        let _door = UnixListener::bind(self.0.join("door")).expect("a socket");
        // macOS has no name that is no text
        let odd = OsStr::from_bytes(b"\xff\xfe odd");
        let is_odd = std::fs::write(self.0.join(odd), b"").is_ok();
        let mut all = home.list(5).await?;
        all.sort_by(|one, two| one.name.cmp(&two.name));
        let mut want = vec![
            ("door".into(), dope_sys::file::Kind::Socket),
            ("file".into(), dope_sys::file::Kind::File),
            ("link".into(), dope_sys::file::Kind::Link),
            ("room".into(), dope_sys::file::Kind::Folder),
        ];
        want.extend(is_odd.then(|| (odd.to_owned(), dope_sys::file::Kind::File)));
        let want = want.into_iter().map(|(name, kind)| Entry { name, kind });
        assert!(want.eq(all.iter().cloned()), "{all:?}");
        let less = home.list(all.len() - 1).await;
        assert_eq!(less, Err(dope_fiber::file::Fault::Long));
        for entry in &all {
            let facts = home.facts(&entry.name).await?;
            assert_eq!(facts.kind, entry.kind, "{:?}", entry.name);
        }
        assert_eq!(home.within("room").await?.list(9).await?, []);

        let (seen, facts) = (
            std::fs::metadata(self.0.join("file")).expect("a file"),
            home.facts("file").await?,
        );
        let open = home.open("file").await?.facts()?;
        let nanos = seen.mtime() as u64 * 1_000_000_000 + seen.mtime_nsec() as u64;
        for facts in [facts, open] {
            assert_eq!((facts.size, facts.changed.get()), (5, nanos));
            assert_eq!((facts.mode, facts.links), (seen.mode() & 0o7777, 1));
            assert_eq!((facts.uid, facts.gid), (seen.uid(), seen.gid()));
            assert_eq!(facts.identity, open.identity);
            assert_eq!(facts.identity.inode, seen.ino());
        }

        // many names, and others have their turn meanwhile
        let room = home.within("room").await?;
        for at in 0..3000 {
            std::fs::write(self.0.join(format!("room/{at}")), b"").expect("a file");
        }
        let beside = beside(&room).select(room.list(3000)).await;
        let Either::Right(all) = beside else {
            panic!("the other has no end");
        };
        assert_eq!(all?.len(), 3000);
        assert_eq!(room.list(2999).await, Err(dope_fiber::file::Fault::Long));
        Ok(())
    }
}

/// looks at one file again and again
#[dope_fiber::fiber]
async fn beside(room: &dope_fiber::file::Dir) {
    let mut count = 0;
    while room.facts("1").await.is_ok() {
        count += 1;
    }
    panic!("gone behind {count} looks");
}

#[test]
fn looks() {
    let (home, root) = home("looks");
    let end = Looks(home).run::<native::Engine, dope_test::Told, 1>(&root);
    assert_eq!(end.expect("a worker"), Ok(()));
}

struct Says;

#[dope_fiber::service]
impl Says {
    async fn serve(&mut self, home: dope_fiber::file::Dir) -> Result<(), dope_fiber::file::Fault> {
        use dope_fiber::Turn;
        let count = home.list(9).await?.len();
        Turn::warn(format_args!("{count} files"));
        Ok(())
    }
}

/// a line from a fiber appears in the log of the program
#[test]
fn says() {
    let (_home, root) = home("says");
    let end = Says.run::<native::Engine, dope_test::Told, 1>(&root);
    assert_eq!(end.expect("a worker"), Ok(()));
    assert_eq!(dope_test::Told::said(), ["warn 0 files"]);
}

struct Nobody;

#[dope_fiber::service]
impl Nobody {
    async fn serve(&mut self, _home: dope_fiber::file::Dir) {}
}

#[test]
fn missing() {
    for (root, why) in [
        ("/nowhere", "No such file"),
        ("/etc/passwd", "Not a directory"),
    ] {
        let end = Nobody.run::<native::Engine, (), 1>(path::Path::new(root));
        let Err(cause) = end else {
            panic!("{root} is no folder")
        };
        let text = cause.to_string();
        assert!(text.contains(root) && text.contains(why), "{text}");
    }
}
