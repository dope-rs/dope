mod peer;
mod serve;

use dope_test::http;
use std::{
    io::{self, Read as _, Write as _},
    os::unix,
    path, process, sync, thread, time,
};

static DATA: [u8; 20_000_000] = {
    let mut data = [b'.'; 20_000_000];
    let mut n = 0;
    while n < data.len() {
        data[n] = (n ^ (n >> 8) ^ (n >> 16)) as u8;
        n += 251;
    }
    data
};

const GET: &str = "GET /0 HTTP/1.1\r\nHost: localhost\r\n\r\n";
const LAST: &str = "GET /0 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
const OK: &str = "HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
const LIMIT: time::Duration = time::Duration::from_secs(12);

struct Site {
    at: std::net::SocketAddr,
    dir: dope_test::Dir,
    plain: std::net::SocketAddr,
    stop: unix::net::UnixStream,
    worker: Option<thread::JoinHandle<()>>,
}

fn listen() -> std::net::TcpListener {
    use dope::socket::{Backlog, Door, option::Set};
    let door = Door {
        depth: Backlog::MAX,
        options: &Set::serve(None),
    };
    let here = ([127, 0, 0, 1], 0).into();
    door.open(here).expect("listen").0.into()
}

fn socket(at: std::net::SocketAddr) -> std::net::TcpStream {
    let peer = std::net::TcpStream::connect_timeout(&at, LIMIT).expect("connect");
    peer.set_nodelay(true).expect("nodelay");
    peer.set_read_timeout(Some(LIMIT)).expect("read");
    peer.set_write_timeout(Some(LIMIT)).expect("write");
    peer
}

fn live(at: std::net::SocketAddr, want: u16) {
    let start = time::Instant::now();
    let mut sock = socket(at);
    loop {
        sock.write_all(&[0, 0]).expect("count");
        let mut count = [0; 2];
        sock.read_exact(&mut count).expect("connections");
        let n = u16::from_be_bytes(count);
        if n == want {
            break;
        }
        assert!(start.elapsed() < LIMIT, "{n} live, wanted {want}");
        thread::park_timeout(time::Duration::from_millis(1));
    }
}

fn dial(
    at: std::net::SocketAddr,
    client: &sync::Arc<rustls::ClientConfig>,
) -> rustls::StreamOwned<rustls::ClientConnection, std::net::TcpStream> {
    let mut sock = socket(at);
    let mut conn =
        rustls::ClientConnection::new(client.clone(), "localhost".try_into().expect("name"))
            .expect("connection");
    conn.complete_io(&mut sock).expect("handshake");
    assert_eq!(conn.handshake_kind(), Some(rustls::HandshakeKind::Full));
    rustls::StreamOwned::new(conn, sock)
}

fn certs(dir: &path::Path) -> dope_tls::Certs<()> {
    dope_tls::Certs::open([(dir.join("cert"), dir.join("key"))]).expect("certs")
}

impl Site {
    fn start(rsa: bool, to: Option<std::net::SocketAddr>) -> Self {
        use std::{
            fs::{Permissions, set_permissions},
            os::unix::fs::PermissionsExt,
            thread::spawn,
        };
        let tls = listen();
        let at = tls.local_addr().expect("address");
        let asks = listen();
        let plain = asks.local_addr().expect("address");
        let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "native");
        set_permissions(&dir, Permissions::from_mode(0o700)).expect("directory");
        if rsa {
            use crate::{issue, names, save};
            use rcgen::PKCS_RSA_SHA256;
            save(&dir, issue(names(["localhost"]), &PKCS_RSA_SHA256));
        } else {
            use dope_test::Cert;
            Cert::new(&dir).expect("cert");
        }
        let certs = certs(&dir);
        let (stop, end) = unix::net::UnixStream::pair().expect("control");
        let ca = dir.join("cert");
        let worker = spawn(move || {
            use crate::native::serve::Start;
            use rustls::pki_types::{CertificateDer, pem::PemObject};
            let server = dope_tls::Server::config(certs, &[], None).expect("config");
            let leaf = CertificateDer::from_pem_file(&ca).expect("leaf");
            let client = dope_tls::Client::config(
                dope_tls::Trust::roots(Some(&ca)).expect("trust"),
                &[],
                None,
            )
            .expect("client");
            Start {
                tls,
                asks,
                end,
                server,
                client,
                leaf,
                to,
            }
            .run();
        });
        Self {
            at,
            dir,
            plain,
            stop,
            worker: Some(worker),
        }
    }

    fn client(&self) -> sync::Arc<rustls::ClientConfig> {
        use rustls::client::Resumption;
        let ca = dope_tls::Trust::roots(Some(&self.dir.join("cert"))).expect("trust");
        let mut client = dope_tls::Client::config(ca, &[], None).expect("config");
        client.resumption = Resumption::disabled();
        client.into()
    }

    fn curl(&self) -> process::Command {
        let mut cmd = process::Command::new("curl");
        cmd.args([
            "-q",
            "-fsS",
            "--max-time",
            "8",
            "--noproxy",
            "*",
            "-4",
            "--cacert",
        ])
        .arg(self.dir.join("cert"));
        cmd
    }

    fn openssl(&self) -> process::Command {
        Self::dial(self.at, &self.dir)
    }

    fn dial(at: std::net::SocketAddr, dir: &path::Path) -> process::Command {
        let mut cmd = process::Command::new("timeout");
        cmd.args(["8", "openssl", "s_client", "-connect"])
            .arg(at.to_string())
            .args([
                "-servername",
                "localhost",
                "-verify_return_error",
                "-CAfile",
            ])
            .arg(dir.join("cert"))
            .stdin(process::Stdio::piped())
            .stdout(process::Stdio::piped())
            .stderr(process::Stdio::piped());
        cmd
    }

    fn ssl(&self, args: &[&str]) -> String {
        let mut child = self
            .openssl()
            .arg("-ign_eof")
            .args(args)
            .spawn()
            .expect("openssl");
        child
            .stdin
            .take()
            .expect("stdin")
            .write_all(LAST.as_bytes())
            .expect("send");
        let out = child.wait_with_output().expect("openssl");
        let mut text = String::from_utf8(out.stdout).expect("stdout");
        text.push_str(&String::from_utf8_lossy(&out.stderr));
        assert!(out.status.success() && text.contains(OK), "{text}");
        text
    }
}

impl Drop for Site {
    fn drop(&mut self) {
        use std::net::Shutdown;
        self.stop.shutdown(Shutdown::Write).expect("stop");
        let result = self.worker.take().expect("worker").join();
        result.expect("ring");
    }
}

fn bytes(out: process::Output, want: &[u8]) {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(out.stdout.len(), want.len());
    assert!(out.stdout == want);
}

fn answer(sock: &mut impl io::Read, n: usize) {
    let reply = http::Answer::read(sock, false).expect("response");
    assert_eq!(
        reply.head.0,
        format!("HTTP/1.1 200 OK\r\ncontent-length: {n}\r\n\r\n")
    );
    assert!(reply.body == DATA[..n]);
}

#[test]
fn curls() {
    let site = Site::start(false, None);
    let url = format!("https://localhost:{}", site.at.port());
    for n in [0, 1, 1000, 16384, 100000, 20000000] {
        let out = site
            .curl()
            .arg(format!("{url}/{n}"))
            .output()
            .expect("curl");
        bytes(out, &DATA[..n]);
    }
    let out = site
        .curl()
        .args(["--tls-max", "1.2", "-w", "%{num_connects}"])
        .arg(format!("{url}/1"))
        .arg(format!("{url}/2"))
        .output()
        .expect("reuse");
    bytes(out, &[DATA[0], b'1', DATA[0], DATA[1], b'0']);
    let out = site
        .curl()
        .arg("-k")
        .arg(format!("https://{}/1000", site.at))
        .output()
        .expect("ip");
    bytes(out, &DATA[..1000]);
    let mut post = site
        .curl()
        .args(["-H", "Expect:", "--data-binary", "@-"])
        .arg(format!("{url}/echo"))
        .stdin(process::Stdio::piped())
        .stdout(process::Stdio::piped())
        .stderr(process::Stdio::piped())
        .spawn()
        .expect("post");
    let body = &DATA[..3_000_000];
    post.stdin
        .take()
        .expect("stdin")
        .write_all(body)
        .expect("body");
    bytes(post.wait_with_output().expect("echo"), body);
}

#[test]
fn suites() {
    let ec = Site::start(false, None);
    let rsa = Site::start(true, None);
    for suite in [
        "TLS_AES_128_GCM_SHA256",
        "TLS_AES_256_GCM_SHA384",
        "TLS_CHACHA20_POLY1305_SHA256",
    ] {
        for group in ["X25519MLKEM768", "X25519", "P-256"] {
            let text = ec.ssl(&["-tls1_3", "-ciphersuites", suite, "-groups", group]);
            assert!(text.contains(suite), "{text}");
        }
    }
    for (site, key) in [(&ec, "ECDSA"), (&rsa, "RSA")] {
        for cipher in [
            "AES128-GCM-SHA256",
            "AES256-GCM-SHA384",
            "CHACHA20-POLY1305",
        ] {
            let suite = format!("ECDHE-{key}-{cipher}");
            for group in ["X25519:P-256", "P-256"] {
                let text = site.ssl(&["-tls1_2", "-cipher", &suite, "-groups", group]);
                assert!(text.contains(&suite), "{text}");
                if group.starts_with("X25519") {
                    assert!(text.contains("Temp Key: X25519"), "{text}");
                }
            }
        }
    }
    for (ver, suite) in [
        ("-tls1_1", "DEFAULT:@SECLEVEL=0"),
        ("-tls1_2", "AES128-SHA"),
    ] {
        let out = rsa
            .openssl()
            .args([ver, "-cipher", suite])
            .output()
            .expect("refusal");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && err.contains("alert number 40"),
            "{err}"
        );
    }
}

#[test]
fn keys() {
    let site = Site::start(false, None);
    for (ver, cmd, event) in [
        ("-tls1_3", "K", "KeyUpdate"),
        ("-tls1_3", "k", "KeyUpdate"),
        ("-tls1_2", "R", "ClientHello"),
    ] {
        use std::io::BufRead as _;
        let mut child = site
            .openssl()
            .args([ver, "-msg"])
            .spawn()
            .expect("interactive");
        let mut send = child.stdin.take().expect("stdin");
        let mut read = io::BufReader::new(child.stdout.take().expect("stdout"));
        let mut text = String::new();
        send.write_all(GET.as_bytes()).expect("first");
        while !text.ends_with("0\r\n\r\n") {
            assert_ne!(read.read_line(&mut text).expect("response"), 0, "{text}");
        }
        let mut trace = String::new();
        send.write_all(format!("{cmd}\n").as_bytes())
            .expect("command");
        while !trace.contains(event) {
            assert_ne!(read.read_line(&mut trace).expect("command"), 0, "{trace}");
        }
        if cmd != "R" {
            send.write_all(LAST.as_bytes()).expect("second");
        }
        read.read_to_string(&mut trace).expect("reply");
        let out = child.wait_with_output().expect("exit");
        if cmd == "R" {
            assert!(
                trace.contains("warning no_renegotiation") && out.status.code() == Some(1),
                "{trace}"
            );
            site.ssl(&["-tls1_2"]);
        } else {
            assert!(
                out.status.success() && trace.contains(OK),
                "{trace}{}{}",
                String::from_utf8_lossy(&out.stderr),
                out.status
            );
            assert_eq!(
                trace.matches("KeyUpdate").count(),
                if cmd == "K" { 2 } else { 1 }
            );
        }
    }
}

#[test]
fn again() {
    let site = Site::start(false, None);
    let none = site.dir.join("none");
    for (ver, label) in [("-tls1_2", "TLSv1.2"), ("-tls1_3", "TLSv1.3")] {
        let text = site.ssl(&[ver, "-sess_out", none.to_str().expect("path")]);
        assert!(text.contains(&format!("New, {label}")), "{text}");
        assert!(!none.exists(), "a session to come again with, {label}");
    }
    let text = site.ssl(&["-tls1_2", "-reconnect"]);
    let count = ["New, TLSv1.2", "Reused"].map(|word| text.matches(word).count());
    assert_eq!(count, [6, 0], "{text}");
}

/// an OpenSSL server with session resumption and early data
struct Other {
    child: process::Child,
    at: std::net::SocketAddr,
}

impl Other {
    fn new(dir: &path::Path) -> Self {
        use std::io::BufRead as _;
        let mut child = process::Command::new("openssl")
            .args(["s_server", "-accept", "127.0.0.1:0", "-early_data"])
            .arg("-cert")
            .arg(dir.join("cert"))
            .arg("-key")
            .arg(dir.join("key"))
            .stdin(process::Stdio::piped())
            .stdout(process::Stdio::piped())
            .stderr(process::Stdio::null())
            .spawn()
            .expect("openssl");
        let said = io::BufReader::new(child.stdout.as_mut().expect("stdout"));
        let at = said.lines().find_map(|line| {
            let line = line.expect("line");
            Some(line.strip_prefix("ACCEPT ")?.parse().expect("address"))
        });
        Self {
            child,
            at: at.expect("address"),
        }
    }
}

impl Drop for Other {
    fn drop(&mut self) {
        self.child.kill().expect("openssl");
        self.child.wait().expect("openssl");
    }
}

#[test]
fn stale() {
    use std::fs;
    let site = Site::start(false, None);
    let other = Other::new(&site.dir);
    let early = site.dir.join("early");
    fs::write(&early, "GET /13 HTTP/1.1\r\nHost: localhost\r\n\r\n").expect("early");
    let early = early.to_str().expect("path");
    for (ver, label) in [("-tls1_2", "TLSv1.2"), ("-tls1_3", "TLSv1.3")] {
        let file = site.dir.join(ver);
        let file = file.to_str().expect("path");
        let mut peer = Site::dial(other.at, &site.dir)
            .args([ver, "-sess_out", file])
            .spawn()
            .expect("openssl");
        let mut said = peer.stdin.take().expect("stdin");
        said.write_all(b"hello\n").expect("send");
        while !path::Path::new(file).exists() {
            thread::park_timeout(time::Duration::from_millis(1));
        }
        drop(said);
        assert!(peer.wait().expect("openssl").success());
        let mut args = vec![ver, "-sess_in", file];
        if ver == "-tls1_3" {
            args.extend(["-early_data", early]);
        }
        let text = site.ssl(&args);
        assert!(text.contains(&format!("New, {label}")), "{text}");
        assert!(!text.contains("Early data was accepted"), "{text}");
        assert_eq!(text.matches("HTTP/1.1 200").count(), 1, "{text}");
    }
}

#[test]
fn crowd() {
    const SEED: u64 = 0x51ab_3d01;
    let site = Site::start(false, None);
    thread::scope(|scope| {
        for i in 0..8 {
            let (at, plain) = (site.at, site.plain);
            let client = site.client();
            scope.spawn(move || {
                use dope_test::Dice;
                let mut peers: Vec<_> = (i..300).step_by(8).map(|_| dial(at, &client)).collect();
                live(plain, 300);
                let mut dice = Dice(SEED + i);
                for _ in 0..20 {
                    for peer in &mut peers {
                        let n = dice.roll(60001);
                        let get = format!("GET /{n} HTTP/1.1\r\nHost: localhost\r\n\r\n");
                        let mut data = get.as_bytes();
                        while data.len() > 1 {
                            let (part, rest) = data.split_at(1 + dice.roll(data.len() - 1));
                            peer.write_all(part).expect("cut");
                            data = rest;
                        }
                        peer.write_all(data).expect("last");
                        answer(peer, n);
                    }
                }
            });
        }
    });
    live(site.plain, 0);
}

#[test]
fn slow() {
    let site = Site::start(false, None);
    let client = site.client();
    let mut slow = dial(site.at, &client);
    let mut fast = dial(site.at, &client);
    let size = 5_000_000;
    write!(slow, "GET /{size} HTTP/1.1\r\nHost: localhost\r\n\r\n").expect("large");
    let mut stalls = 0;
    for _ in 0..200 {
        let start = time::Instant::now();
        let reply = http::Answer::ask(&mut fast, "GET /0", "").expect("reply");
        reply.check(200, b"");
        assert_eq!(reply.head.0, OK);
        stalls += u32::from(start.elapsed() > time::Duration::from_millis(35));
    }
    answer(&mut slow, size);
    assert!(stalls < 5, "{stalls}");
}

#[test]
fn closes() {
    let site = Site::start(false, None);
    let text = site.ssl(&["-state"]);
    assert!(
        text.contains("closed") && !text.contains("unexpected eof"),
        "{text}"
    );
    let client = site.client();
    for first in [true, false] {
        let mut peer = dial(site.at, &client);
        if first {
            peer.conn.send_close_notify();
            peer.flush().expect("notify");
        } else {
            peer.write_all(LAST.as_bytes()).expect("close");
            answer(&mut peer, 0);
        }
        assert_eq!(peer.read(&mut [0]).expect("close_notify"), 0);
        assert_eq!(peer.sock.read(&mut [0]).expect("FIN"), 0);
    }
    drop(dial(site.at, &client));
    live(site.plain, 0);
    let mut stray = dope_test::Server::reach(site.at).expect("a stray client");
    stray.write_all(b"GET / HTTP/1.1\r\n\r\n").expect("plain");
    let mut alert = Vec::new();
    stray.read_to_end(&mut alert).expect("an orderly end");
    assert_eq!(alert, [21, 3, 3, 0, 2, 2, 50]);
}

#[test]
fn knocks() {
    let site = Site::start(true, None);
    let client = site.client();
    let mut old = dial(site.at, &client);
    let mut peers = [(); 8].map(|()| {
        let mut sock = dope_test::Server::reach(site.at).expect("TLS");
        let mut conn =
            rustls::ClientConnection::new(client.clone(), "localhost".try_into().expect("name"))
                .expect("client");
        assert!(conn.write_tls(&mut sock).expect("hello") > 0);
        rustls::StreamOwned::new(conn, sock)
    });
    let mut fresh = dial(site.at, &client);
    for peer in [&mut old, &mut fresh].into_iter().chain(&mut peers) {
        let reply = http::Answer::ask(peer, "GET /0", "").expect("reply");
        reply.check(200, b"");
        assert_eq!(
            peer.conn.handshake_kind(),
            Some(rustls::HandshakeKind::Full)
        );
    }
    live(site.plain, 10);
}

#[test]
fn dials() {
    use crate::native::peer::accept;
    const ROUNDS: u16 = 500;
    fn check(sock: &mut impl io::Read, want: &[u8]) {
        let mut buf = [0; ROUNDS as usize];
        let got = &mut buf[..want.len()];
        sock.read_exact(got).expect("response");
        assert_eq!(got, want);
    }
    let listener = listen();
    listener.set_nonblocking(true).expect("listener");
    let to = listener.local_addr().expect("peer");
    let site = Site::start(false, Some(to));
    let door = dope_tls::Server::config(certs(&site.dir), &[], None).expect("config");
    let config = door.as_ref().clone();
    let mut asks = [(); 2].map(|()| socket(site.plain));
    for sock in &mut asks {
        sock.write_all(&1u16.to_be_bytes()).expect("first");
    }
    let mut peers = [accept(&listener, &config), accept(&listener, &config)];
    for peer in &mut peers {
        peer.conn
            .complete_io(&mut peer.sock)
            .expect("server handshake");
    }
    for n in 1..=ROUNDS {
        if n != 1 {
            for sock in &mut asks {
                sock.write_all(&n.to_be_bytes()).expect("ask");
            }
        }
        let data = &DATA[..n as usize];
        for peer in &mut peers {
            check(peer, &n.to_be_bytes());
            peer.write_all(data).expect("answer");
        }
        for sock in &mut asks {
            check(sock, data);
        }
    }
    for sock in &mut asks {
        sock.write_all(&(ROUNDS + 1).to_be_bytes()).expect("next");
    }
    for mut peer in peers {
        check(&mut peer, &(ROUNDS + 1).to_be_bytes());
    }
    for sock in &mut asks {
        check(sock, b"lost");
    }
    let listener = listen();
    listener.set_nonblocking(true).expect("listener");
    let bad = Site::start(true, Some(listener.local_addr().expect("peer")));
    let mut sock = socket(bad.plain);
    sock.write_all(&8u16.to_be_bytes()).expect("ask");
    let mut peer = accept(&listener, &config);
    assert!(peer.read(&mut [0]).is_err());
    check(&mut sock, b"cert");
}
