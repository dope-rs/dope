use dope_dns::invalid;
use std::{net, num};

#[test]
fn name() {
    for (input, text) in [
        ("API.Example.", "api.example"),
        ("API.Ex_ample", "api.ex_ample"),
        ("a", "a"),
    ] {
        assert_eq!(dope_dns::Name::parse(input).expect("name").as_str(), text);
    }
    let label = "a".repeat(64);
    let full = [&label[..63]; 4].join(".");
    let most = &full[..253];
    assert_eq!(dope_dns::Name::parse(most).expect("name").as_str(), most);
    for (input, cause) in [
        ("", invalid::Name::Label { at: 0, length: 0 }),
        (".", invalid::Name::Label { at: 0, length: 0 }),
        ("api..example", invalid::Name::Label { at: 4, length: 0 }),
        ("api.example..", invalid::Name::Label { at: 12, length: 0 }),
        (&label, invalid::Name::Label { at: 0, length: 64 }),
        ("-api.example", invalid::Name::Hyphen(0)),
        ("api.example-", invalid::Name::Hyphen(11)),
        ("api!.example", invalid::Name::Byte { at: 3, byte: b'!' }),
        (&full, invalid::Name::Length(255)),
    ] {
        assert_eq!(dope_dns::Name::parse(input).err(), Some(cause), "{input}");
    }
}

fn target(input: &str) -> Result<String, invalid::Target> {
    Ok(input.parse::<dope_dns::Target>()?.to_string())
}

#[test]
fn targets() {
    for (input, want) in [
        ("API.example:443", "api.example:443"),
        ("api.example:0443", "api.example:443"),
        ("127.0.0.1:443", "127.0.0.1:443"),
        ("[2001:db8::1]:8443", "[2001:db8::1]:8443"),
        ("[fe80::1%7]:443", "[fe80::1%7]:443"),
    ] {
        assert_eq!(target(input).as_deref(), Ok(want));
    }
    let byte = |at, byte| Err(invalid::Target::Name(invalid::Name::Byte { at, byte }));
    for (input, want) in [
        ("::1", byte(0, b':')),
        ("2001:db8::1:443", byte(4, b':')),
        ("api.example:443:53", byte(11, b':')),
        ("[::1:443", byte(0, b'[')),
        ("[fe80::1%eth0]:1", byte(0, b'[')),
        ("api.example", Err(invalid::Target::Missing)),
        (
            "-api.example:1",
            Err(invalid::Target::Name(invalid::Name::Hyphen(0))),
        ),
    ] {
        assert_eq!(target(input), want, "{input}");
    }
    for input in [
        "api.example:0",
        "127.0.0.1:0",
        "a:",
        "a:x",
        "a:+1",
        "a:65536",
    ] {
        assert_eq!(target(input), Err(invalid::Target::Port), "{input}");
    }
}

#[test]
fn usual() {
    let usual = num::NonZero::new(443);
    for (input, want, host) in [
        ("API.example", "api.example:443", "api.example"),
        ("api.example:80", "api.example:80", "api.example"),
        ("127.0.0.1", "127.0.0.1:443", "127.0.0.1"),
        ("[2001:db8::1]", "[2001:db8::1]:443", "2001:db8::1"),
        ("[2001:db8::1]:80", "[2001:db8::1]:80", "2001:db8::1"),
    ] {
        let target = dope_dns::Target::parse(input, usual).expect(input);
        assert_eq!((target.to_string().as_str(), &*target.host()), (want, host));
    }
    for input in ["", "::1", "[::1", "[127.0.0.1]", "a:", "a:0", "[a]"] {
        assert!(dope_dns::Target::parse(input, usual).is_err(), "{input}");
    }
}

#[test]
fn parts() {
    let port = num::NonZero::<u16>::MIN;
    let peer = |text: &str| {
        dope_dns::Target::Peer((&text.parse::<net::SocketAddr>().expect("peer")).into())
    };
    assert!(dope_dns::Target::new("::1", port) == Ok(peer("[::1]:1")));
    assert!(dope_dns::Target::new("10.0.0.1", port) == Ok(peer("10.0.0.1:1")));
    assert!(
        dope_dns::Target::new("a.b", port)
            == Ok(dope_dns::Target::Name(
                dope_dns::Name::parse("a.b").expect("name").into(),
                port
            ))
    );
    assert!(dope_dns::Target::new("a..b", port) == Err(invalid::Name::Label { at: 2, length: 0 }));
}

fn server(last: u8) -> net::SocketAddr {
    ([127, 0, 0, last], 53).into()
}

#[test]
fn servers() {
    let full = dope_dns::Servers::new((1..=4).map(server)).expect("servers");
    let want: Vec<_> = (1..=4).map(server).collect();
    let list = |servers: &dope_dns::Servers| -> Vec<_> {
        servers.as_ref().iter().map(|one| one.into_std()).collect()
    };
    assert_eq!(list(&full), want);
    let zero = net::SocketAddr::from(([127, 0, 0, 1], 0));
    for (input, cause) in [
        (vec![], invalid::Servers::Empty),
        (vec![zero], invalid::Servers::Port(zero)),
        (
            vec![server(1), server(2), server(1)],
            invalid::Servers::Repeat(server(1)),
        ),
        (
            (1..=5).map(server).collect(),
            invalid::Servers::More(server(5)),
        ),
    ] {
        assert_eq!(dope_dns::Servers::new(input).err(), Some(cause));
    }
    let text = "# a comment\nsearch example\nnameserver 127.0.0.1\n\tnameserver ::1 # local\n\
                nameserver 127.0.0.1\noptions edns0\nnameserver 127.0.0.3\nnameserver 127.0.0.4\n\
                nameserver 127.0.0.5\n";
    let six = net::SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], 53));
    let file = dope_dns::Servers::parse(text).expect("servers");
    assert_eq!(list(&file), [server(1), six, server(3), server(4)]);
    let none = dope_dns::Servers::parse("search a\n").expect("the one of this machine");
    assert_eq!(list(&none), [server(1)]);
    for text in ["nameserver\n", "nameserver x\n", "nameserver 1.1.1.1:53\n"] {
        assert!(matches!(
            dope_dns::Servers::parse(text),
            Err(invalid::Servers::Address { line: 1, .. })
        ));
    }
}
