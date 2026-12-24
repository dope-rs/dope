use crate::lanes;
use dope::{timer, wake};
use dope_manifold::chore;
use std::{io, net, ops};

struct Peers {
    server: net::TcpListener,
    lanes: Vec<(net::TcpStream, usize)>,
    clients: Vec<(net::TcpStream, u32, Vec<u8>)>,
    start: timer::Tick,
    done: u32,
}

fn read(peer: &mut net::TcpStream, bytes: &mut [u8]) -> usize {
    use std::io::Read;
    match peer.read(bytes) {
        Ok(0) => panic!("peer ended"),
        Ok(n) => n,
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => 0,
        Err(e) => panic!("{e}"),
    }
}

impl<'d> chore::Chore<'d> for Peers {
    type Host = lanes::App<'d>;
    type Work = ();
    type Out = ();

    fn turn(
        &mut self,
        _: &mut (),
        _: &mut lanes::App<'d>,
        now: timer::Tick,
        _: wake::Wake<'d>,
    ) -> ops::ControlFlow<(), timer::Due> {
        use std::io::Write;
        assert!(now.since(self.start).get() < 10_000, "done {}", self.done);
        match self.server.accept() {
            Ok((lane, _)) => {
                lane.set_nonblocking(true).expect("nonblocking");
                lane.set_nodelay(true).expect("no delay");
                self.lanes.push((lane, 7));
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(e) => panic!("{e}"),
        }
        for (lane, skip) in &mut self.lanes {
            let mut bytes = [0; 512];
            let n = read(lane, &mut bytes);
            let head = n.min(*skip);
            *skip -= head;
            lane.write_all(&bytes[head..n]).expect("reply");
        }
        for (client, id, answer) in &mut self.clients {
            let mut bytes = [0; 32];
            let n = read(client, &mut bytes);
            answer.extend_from_slice(&bytes[..n]);
            if answer.last() == Some(&b'\n') {
                assert_eq!(answer, format!("= {id}\n").as_bytes());
                self.done += 1;
                answer.clear();
                *id += lanes::ROWS;
                if *id < 2000 {
                    writeln!(client, "{id}").expect("next");
                }
            }
        }
        if self.done == 2000 {
            assert_eq!(self.lanes.len(), 8);
            ops::ControlFlow::Break(())
        } else {
            ops::ControlFlow::Continue(timer::Due::PAST)
        }
    }
}

#[test]
fn real() {
    use crate::lanes::{Shop, open, peer};
    use dope::native::Engine;
    use std::io::Write;
    let server = net::TcpListener::bind(peer(0)).expect("server");
    server.set_nonblocking(true).expect("nonblocking");
    let listen = net::TcpListener::bind(peer(0)).expect("listener");
    let port = listen.local_addr().expect("port");
    open::<Shop, Engine>(
        server.local_addr().expect("server"),
        Some(&listen),
        |mut work| {
            let mut clients = Vec::new();
            for id in 0..lanes::ROWS {
                let mut client = net::TcpStream::connect(port).expect("client");
                client.set_nonblocking(true).expect("nonblocking");
                writeln!(client, "{id}").expect("query");
                clients.push((client, id, Vec::new()));
            }
            let peers = Peers {
                server,
                clients,
                lanes: Vec::new(),
                start: work.ring.now(),
                done: 0,
            };
            use dope_manifold::chore::Chores;
            let mut front = Chores::new(peers, &mut work.host);
            work.drive(&mut front).expect("answers");
            assert_eq!(work.host.trace.peers.len(), 8);
            assert!(work.host.trace.errors.is_empty());
        },
    );
}
