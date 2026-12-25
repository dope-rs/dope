//! one loop, whoever gives and whoever takes

use dope::native;
use dope_fiber::{
    Service as _,
    file::{self, pipe},
    several,
};
use std::{io, os::unix, path, thread};

const SHORT: std::time::Duration = std::time::Duration::from_millis(50);
const SIZE: usize = (3 << 20) + 7;

fn text() -> Vec<u8> {
    (0..SIZE).map(|at| (at % 251) as u8).collect()
}

/// a socket in the folder, and what is done with each that comes
fn local(
    dir: &path::Path,
    mut act: impl FnMut(unix::net::UnixStream) -> io::Result<()> + Send + 'static,
) -> path::PathBuf {
    use std::os::unix::net::UnixListener;
    let path = dir.join("door");
    let door = UnixListener::bind(&path).expect("a socket");
    thread::spawn(move || {
        while let Ok((peer, _)) = door.accept() {
            let _ = act(peer);
        }
    });
    path
}

fn tcp(
    mut act: impl FnMut(std::net::TcpStream) -> io::Result<()> + Send + 'static,
) -> std::net::SocketAddr {
    let door = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).expect("a socket");
    let at = door.local_addr().expect("an address");
    thread::spawn(move || {
        while let Ok((peer, _)) = door.accept() {
            let _ = act(peer);
        }
    });
    at
}

fn back(mut peer: impl io::Read + io::Write) -> io::Result<()> {
    let mut room = vec![0; 70_000];
    loop {
        match peer.read(&mut room)? {
            0 => return Ok(()),
            count => peer.write_all(&room[..count])?,
        }
    }
}

/// what comes goes there, up to `most` bytes or the end
#[dope_fiber::fiber]
async fn copy(come: &mut pipe::Come, out: &mut pipe::Out, most: usize) -> Result<usize, pipe::Cut> {
    let mut count = 0;
    while count < most
        && let Some(bytes) = come.read().await?
    {
        count += bytes.len();
        out.send(bytes).await?;
    }
    Ok(count)
}

struct Echo(path::PathBuf, std::net::SocketAddr);

#[dope_fiber::service]
impl Echo {
    async fn serve(&mut self, home: file::Dir, wires: file::wires::Wires<1>) {
        home.write("there", text()).await.expect("a file");
        for to in [
            file::wires::Peer::from(&self.0),
            file::wires::Peer::from(self.1),
        ] {
            let pipe::Pipe { mut come, mut out } = wires.dial(to).await.expect("somebody");
            let second = wires.dial(to).select(dope_fiber::time::sleep(SHORT)).await;
            assert!(
                matches!(second, several::Either::Right(())),
                "one at a time"
            );
            // a read that is given up loses nothing
            let none = come.read().select(dope_fiber::time::sleep(SHORT)).await;
            assert!(matches!(none, several::Either::Right(())));
            let mut there = home.come("there").await.expect("a file");
            let mut back = home.stage("back").await.expect("a file");
            let both = (
                copy(&mut there, &mut out, usize::MAX),
                copy(&mut come, &mut back, SIZE),
            );
            assert_eq!(both.join().await, (Ok(SIZE), Ok(SIZE)), "{to:?}");
            // our end is heard over there, and theirs here
            assert_eq!(out.finish().await, Ok(()));
            assert_eq!(come.read().await, Ok(None));
            assert_eq!(back.finish().await, Ok(()));
            let heard = home.read("back", SIZE).await.expect("a file");
            assert!(heard == text(), "{to:?}");
        }
    }
}

#[test]
fn echo() {
    let home = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "echo");
    let echo = Echo(local(&home, back), tcp(back));
    let end = echo.run::<native::Engine, (), 2>((&*home, ()));
    end.expect("a service");
}

/// more than the system holds for a socket
fn long() -> Vec<u8> {
    text().repeat(12)
}

struct Slow(path::PathBuf, std::net::SocketAddr);

#[dope_fiber::service]
impl Slow {
    async fn serve(&mut self, wires: file::wires::Wires<2>) {
        // whoever listens there does not read yet: the message is given up, and goes with the next one
        let text = long();
        for to in [
            file::wires::Peer::from(&self.0),
            file::wires::Peer::from(self.1),
        ] {
            let pipe::Pipe { mut come, mut out } = wires.dial(to).await.expect("somebody");
            let half = out.send(&text).select(dope_fiber::time::sleep(SHORT)).await;
            assert!(matches!(half, several::Either::Right(())), "{to:?}");
            assert_eq!(out.send(b"more").await, Ok(()));
            let half = out.send(&text).select(dope_fiber::time::sleep(SHORT)).await;
            assert!(matches!(half, several::Either::Right(())), "{to:?}");
            // the end comes behind all that was said
            assert_eq!(out.finish().await, Ok(()));
            let heard = come.read().into_owned().await;
            let want = format!("{} true", 2 * text.len() + 4);
            assert_eq!(heard, Ok(Some(want.into_bytes())), "{to:?}");
        }
    }
}

fn late(mut peer: impl io::Read + io::Write) -> io::Result<()> {
    let mut all = Vec::new();
    for wait in [4, 4] {
        use std::thread::sleep;
        sleep(wait * SHORT);
        let mut room = vec![0; 12 * SIZE];
        peer.read_exact(&mut room)?;
        all.extend(room);
    }
    peer.read_to_end(&mut all)?;
    let is_right = all == [&long()[..], b"more", &long()].concat();
    // in one piece, for the other side reads once
    peer.write_all(format!("{} {is_right}", all.len()).as_bytes())
}

#[test]
fn slow() {
    let home = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "slow");
    let end = Slow(local(&home, late), tcp(late)).run::<native::Engine, (), 1>(());
    end.expect("a service");
}

struct Broken(path::PathBuf);

#[dope_fiber::service]
impl Broken {
    async fn serve(&mut self, wires: file::wires::Wires<1>) {
        use dope_fiber::file::wires::Fault;
        use dope_sys::socket::Connect;
        let mut pipe = wires.dial(&self.0).await.expect("somebody");
        assert_eq!(pipe.come.read().await, Ok(None));
        for _ in 0..2 {
            use dope_sys::kernel::Error;
            let end = pipe.out.send(b"to nobody").await;
            let end = end.map_err(|cut| cut.to_string());
            assert_eq!(end, Err(Error::EPIPE.to_string()));
        }
        drop(pipe);

        let none = self.0.with_file_name("none");
        let end = wires.dial(&none).await;
        assert!(matches!(end, Err(Fault::Dial(Connect::Missing(_)))));
        let long = path::Path::new("/").join("x".repeat(200));
        assert!(matches!(wires.dial(&long).await, Err(Fault::Path(_))));
        let door =
            std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).expect("a socket");
        let gone = door.local_addr().expect("an address");
        drop(door);
        let end = wires.dial(gone).await;
        assert!(matches!(end, Err(Fault::Dial(Connect::Refused(_)))));
    }
}

#[test]
fn broken() {
    let home = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "broken");
    let path = local(&home, |peer| {
        drop(peer);
        Ok(())
    });
    let end = Broken(path).run::<native::Engine, (), 1>(());
    end.expect("a service");
}
