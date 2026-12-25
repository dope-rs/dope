use dope::file::path;

#[test]
fn relative() {
    for (text, home, leaf) in [
        (
            &b"css/old/site.css"[..],
            Some(&b"css/old"[..]),
            &b"site.css"[..],
        ),
        (b"css/a", Some(b"css"), b"a"),
        (b"a", None, b"a"),
    ] {
        let way = path::Relative::parse(text).expect("path");
        let (above, name) = way.split();
        assert_eq!(above.map(|way| way.as_bytes()), home);
        assert_eq!(name.as_bytes(), leaf);
        let again = above.map(|way| way.split());
        assert_eq!(
            again.map(|(above, name)| (above.is_some(), name.as_bytes().len())),
            home.map(|home| (home.contains(&b'/'), 3))
        );
        assert_eq!(path::Own::from(name).lend().as_bytes(), leaf);
    }
    let long = [b'n'; 256];
    for (bytes, error) in [
        (&b""[..], path::Error::Empty),
        (b"a//b", path::Error::Empty),
        (b"/a", path::Error::Empty),
        (b"a/../b", path::Error::Parent { offset: 2 }),
        (b".", path::Error::Dot { length: 1 }),
        (b"a\0b", path::Error::Nul { position: 1 }),
        (
            &long,
            path::Error::Part {
                offset: 0,
                length: 256,
                limit: 255,
            },
        ),
    ] {
        assert_eq!(path::Relative::parse(bytes).err(), Some(error));
    }
}

#[test]
fn own() {
    let long = [b'n'; 255];
    for text in [&b"a"[..], &[b'n'; 61], &[b'n'; 62], &long] {
        use std::ffi::CString;
        let way = path::Relative::parse(text).expect("path");
        for own in [path::Own::from(way), path::Own::from(way).clone()] {
            assert_eq!(own.lend().as_bytes(), text);
            assert_eq!(own.lend().split().1.as_bytes(), text);
        }
        assert_eq!(CString::from(way).as_bytes(), text);
        assert_eq!(way.ended(b"").expect("the same").lend().as_bytes(), text);
    }
    let way = path::Relative::parse(b"css/site.css").expect("path");
    let packed = way.ended(b".br").expect("one name");
    assert_eq!(packed.lend().split().1.as_bytes(), b"site.css.br");
    for end in [&b"/x"[..], b".\0", &long] {
        assert!(way.ended(end).is_none());
    }
    let whole = path::Relative::parse(&long[..252]).expect("path");
    assert!(whole.ended(b".br").is_some() && whole.ended(b".zst").is_none());
}

/// a trusted path may lead anywhere
#[test]
fn program() {
    use dope::file::path::Encode;
    use std::path::Path;
    for text in ["/etc/ssl/a.pem", "../a.pem", "./a//b/..", ""] {
        let name = Encode::name(Path::new(text)).expect("no zero");
        assert_eq!(name.as_bytes(), text.as_bytes());
        assert!(path::Relative::parse(text.as_bytes()).is_err());
    }
    let zero = Encode::name(Path::new("/etc/a\0b"));
    assert!(matches!(zero, Err(Encode::Nul { position: 6 })));
}

#[test]
fn letters() {
    const PLAIN: u128 = {
        use dope::file::path::LETTERS;
        LETTERS & !(1 << b'%')
    };
    for (text, want) in [
        (&b"css/site.css"[..], None),
        (b"css/a%20b", Some(path::Error::Letter { offset: 5 })),
        (b"css/.git/x", Some(path::Error::Hidden { offset: 4 })),
        (b".env", Some(path::Error::Hidden { offset: 0 })),
        (b"css/..", Some(path::Error::Parent { offset: 4 })),
        ("sch\u{f6}n".as_bytes(), None),
    ] {
        let read = path::Relative::read::<PLAIN, false>(text);
        assert_eq!(read.map(|way| way.as_bytes()), want.map_or(Ok(text), Err));
        assert_eq!(path::Relative::parse(text).is_ok(), text != b"css/..");
    }
}
