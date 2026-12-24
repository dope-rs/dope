use std::{io, net, process, time};

const WAIT: time::Duration = time::Duration::from_secs(10);

/// a child process that listens until dropped
pub struct Server {
    child: process::Child,
    pub addr: net::SocketAddr,
}

impl Server {
    /// a listener as `Listen` wants it: its first promise is no more than the kernel will hold
    pub fn door() -> net::TcpListener {
        use dope::socket::{Backlog, Door, option::Set};
        let door = Door {
            depth: Backlog::fixed::<128>(),
            options: &Set::serve(None),
        };
        let (file, _) = door.open(([127, 0, 0, 1], 0).into()).expect("a door");
        net::TcpListener::from(file)
    }

    /// unused addresses; TIME_WAIT keeps their ports from other programs for a minute
    pub fn free<const N: usize>() -> io::Result<[net::SocketAddr; N]> {
        let doors = [(); N].map(|()| net::TcpListener::bind(("127.0.0.1", 0)));
        let mut addrs = [net::SocketAddr::from(([127, 0, 0, 1], 0)); N];
        for (addr, door) in addrs.iter_mut().zip(doors) {
            use std::{net::Shutdown, os::fd::OwnedFd};
            let door = door?;
            *addr = door.local_addr()?;
            let peer = net::TcpStream::connect(*addr)?;
            drop(door.accept()?);
            drop(peer);
            net::TcpStream::from(OwnedFd::from(door)).shutdown(Shutdown::Both)?;
        }
        Ok(addrs)
    }

    /// runs this test binary with `--door`, the address and `args`
    pub fn new(args: &[&str]) -> io::Result<Self> {
        Self::run(args, process::Stdio::inherit())
    }

    /// like `new`, `stop` returns its stderr
    pub fn heard(args: &[&str]) -> io::Result<Self> {
        Self::run(args, process::Stdio::piped())
    }

    fn run(args: &[&str], stderr: process::Stdio) -> io::Result<Self> {
        use std::env::current_exe;
        let [addr] = Self::free()?;
        let mut command = process::Command::new(current_exe()?);
        command.arg("--door").arg(addr.to_string()).args(args);
        Self::start(command.stderr(stderr), addr)
    }

    /// runs a program and waits until it listens at `addr`
    pub fn start(command: &mut process::Command, addr: net::SocketAddr) -> io::Result<Self> {
        use std::time::Instant;
        let child = command.spawn()?;
        let mut server = Self { child, addr };
        let begin = Instant::now();
        while let Err(cause) = net::TcpStream::connect(addr) {
            use std::thread::sleep;
            if let Some(status) = server.child.try_wait()? {
                return Err(io::Error::other(format!("{command:?} ended, {status}")));
            }
            if begin.elapsed() > WAIT {
                return Err(cause);
            }
            sleep(time::Duration::from_millis(5));
        }
        Ok(server)
    }

    pub fn dial(&self) -> io::Result<net::TcpStream> {
        Self::reach(self.addr)
    }

    /// a connection with read and write timeouts
    pub fn reach(addr: net::SocketAddr) -> io::Result<net::TcpStream> {
        let peer = net::TcpStream::connect(addr)?;
        peer.set_nodelay(true)?;
        peer.set_read_timeout(Some(WAIT))?;
        peer.set_write_timeout(Some(WAIT))?;
        Ok(peer)
    }

    pub fn id(&self) -> u32 {
        self.child.id()
    }

    /// sends SIGTERM, returns its status and piped output
    pub fn stop(mut self) -> io::Result<process::Output> {
        use std::io::Read as _;
        let pid = self.child.id().to_string();
        let kill = process::Command::new("kill")
            .args(["-TERM", &pid])
            .status()?;
        if !kill.success() {
            return Err(io::Error::other(format!("kill {pid}, {kill}")));
        }
        let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
        if let Some(mut pipe) = self.child.stdout.take() {
            pipe.read_to_end(&mut stdout)?;
        }
        if let Some(mut pipe) = self.child.stderr.take() {
            pipe.read_to_end(&mut stderr)?;
        }
        Ok(process::Output {
            status: self.child.wait()?,
            stdout,
            stderr,
        })
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        use std::thread::panicking;
        let end = self.child.kill().and_then(|()| self.child.wait());
        assert!(end.is_ok() || panicking(), "{end:?}");
    }
}
