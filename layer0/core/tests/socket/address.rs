use dope::socket;
use dope_sys::socket::addr;
use std::os::unix::ffi::OsStrExt as _;

fn path(bytes: &[u8]) -> Result<socket::Unix, addr::Path> {
    use std::{ffi::OsStr, path::Path};
    socket::Unix::try_from(Path::new(OsStr::from_bytes(bytes)))
}

#[test]
fn paths() {
    let long = [b'a'; 256];
    let Err(addr::Path::Length(limit)) = path(&long) else {
        panic!("a path longer than any native address")
    };
    assert_eq!(limit.need, long.len());
    let most = limit.spare;

    assert!(matches!(path(b""), Err(addr::Path::Empty)));
    assert!(path(&long[..=most]).is_err());
    assert!(matches!(
        path(b"test/dope\0suffix"),
        Err(addr::Path::Nul { offset: 9 })
    ));

    let full = path(&long[..most]).expect("native path limit");
    let short = path(&long[..most - 1]).expect("shorter path");
    assert!(full == path(&long[..most]).expect("same path"));
    assert!(full != short);
    for (address, len) in [(full, most), (short, most - 1)] {
        assert_eq!(address.as_path().as_os_str().as_bytes(), &long[..len]);
    }
}
