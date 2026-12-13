use std::{
    fs, io,
    os::unix::fs::{PermissionsExt as _, symlink},
};

use dope_core::Errno;
use dope_test::harness::support::file::{Directory, Error, Root};

#[test]
fn preserves_targets() {
    let base = Root::try_new()
        .expect("fixture root")
        .path()
        .canonicalize()
        .expect("absolute fixture base");
    let outside =
        Directory::try_with(&base, "directory_target", cleanup).expect("external fixture");
    let retained = outside.path().join("retained");
    fs::write(&retained, b"retained").expect("external file");
    let root = Directory::try_with(&base, "directory_root", cleanup).expect("removed fixture");
    let child = root.path().join("child");
    fs::create_dir(&child).expect("nested directory");
    fs::write(child.join("data"), b"removed").expect("nested file");
    for link in [child.join("link").as_path(), root.path()] {
        symlink(outside.path(), link).expect("external symlink");
        root.try_remove().expect("remove without following symlink");
        assert_eq!(fs::read(&retained).expect("external file"), b"retained");
    }
    assert!(!root.path().try_exists().expect("removed root"));

    fs::write(root.path(), b"regular").expect("root replaced by regular file");
    assert!(matches!(
        root.try_remove(),
        Err(Error::Syscall(Errno::NOT_DIRECTORY))
    ));
    assert_eq!(
        fs::read(root.path()).expect("regular root remains"),
        b"regular"
    );
    fs::remove_file(root.path()).expect("regular root cleanup");
    assert!(matches!(
        root.try_remove(),
        Err(Error::Syscall(Errno::NOT_FOUND))
    ));
}

#[test]
fn cleans_failed_scope() {
    let base = Root::try_new().expect("fixture root");
    for explicit in [false, true] {
        let mut report = None;
        let root = Directory::try_with(base.path(), "directory_scope", |result| {
            report = Some(result)
        })
        .expect("scope fixture");
        let path = root.path().to_owned();
        if explicit {
            root.try_close().expect("explicit cleanup");
            assert!(report.is_none());
        } else {
            let result = (|| -> io::Result<()> {
                let root = root;
                fs::read(root.path().join("missing"))?;
                Ok(())
            })();
            assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::NotFound));
            assert!(matches!(report, Some(Ok(()))));
        }
        assert!(!path.try_exists().expect("scope cleanup"));
    }

    let mut removed = None;
    {
        let root = Directory::try_with(base.path(), "directory_missing", |result| {
            removed = Some(result)
        })
        .expect("missing fixture");
        fs::remove_dir(root.path()).expect("remove fixture before its owner");
    }
    assert!(matches!(
        removed,
        Some(Err(Error::Syscall(Errno::NOT_FOUND)))
    ));
}

#[test]
fn keeps_cleanup_owner() {
    let parent = Directory::try_new("directory_owner", cleanup).expect("parent fixture");
    let path = parent.path().to_owned();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o300))
        .expect("write and search without directory read");
    let mut called = false;
    let seen = &mut called;
    let child = Directory::try_with(&path, "child", move |result| {
        *seen = true;
        cleanup(result);
        drop(parent);
    })
    .expect("known child creation");
    let removed = child.try_remove();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700))
        .expect("restore parent cleanup permissions");
    removed.expect("removal needs no parent directory read");
    assert!(!child.path().try_exists().expect("removed child"));
    fs::write(child.path(), b"regular").expect("regular child");
    assert!(matches!(
        child.try_close(),
        Err(Error::Syscall(Errno::NOT_DIRECTORY))
    ));
    assert!(!called);
    assert!(!path.try_exists().expect("observer owner cleanup"));
}

fn cleanup(result: Result<(), Error>) {
    match result {
        Err(Error::Syscall(Errno::NOT_FOUND)) => {}
        result => result.expect("fixture cleanup"),
    }
}
