use dope::queue;
use dope_test::play;
use o3::proof::region;
use std::mem;

pub mod common;

enum Run {
    Same(play::Net),
    Other,
}

impl queue::Start<play::Engine> for Run {
    type Store = queue::Room;
    type Bed<'d> = [mem::MaybeUninit<queue::Peer>; 3];
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, play::Engine>,
        _: region::Sprout<'d, ()>,
        room: &'d mut Self::Store,
        peers: &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use crate::common::{End, NOW};
        use dope::{
            queue::{Connect, Half, One, Tag},
            timer::Due,
        };
        use dope_sys::socket::addr::Internet;
        use dope_test::play::What;
        use std::{iter::repeat_n, net::SocketAddr};

        let (second, first) = peers.split_at_mut(1);
        let field = ring.lease::<Tag<1>>().expect("first");
        let (lane, mut rows) = field.lane(first, repeat_n(queue::Peer::BLANK, 2));
        let field = ring.lease::<Tag<2>>().expect("second");
        let (other, _) = field.lane(second, [queue::Peer::BLANK].into_iter());
        let mut loan = rows.nth(1).expect("row").hide();
        let net = match self {
            Self::Same(net) => net,
            Self::Other => {
                other.show(loan);
                return;
            }
        };
        let address = SocketAddr::from(([127, 0, 0, 1], 80));
        *loan = queue::Peer::from(&Internet::from(&address));
        let slot = ring.files(1).expect("file").at(0);
        let (loan, index) = lane.show(loan);
        assert_eq!(index, 1);
        let (sent, _) = loan.submit::<Connect, _>(common::Setup::slots::<One>(ring), slot);
        ring.enter(NOW, Due::PAST);
        net.at(1).done(What::Connect);
        let (loan, result, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        assert_eq!((result, lane.index(&loan)), (Ok(()), 1));
        assert_eq!(loan.address().expect("peer").into_std(), address);

        let field = ring.lease::<Tag<3>>().expect("pages");
        let (lane, mut rows) = room.lane(field);
        let mut page = rows.next().expect("page");
        page.push(b"abc").expect("bytes");
        let (front, tail) = Half::cut(page);
        let mut front = front.hide();
        assert_eq!(front.get(), b"abc");
        front.input().take(1);
        let _ = lane
            .reveal(front)
            .submit(common::Setup::slots::<One>(ring), slot);
        ring.enter(NOW, Due::PAST);
        assert_eq!(net.at(1).sent(usize::MAX), b"bc");
        let (front, sent, _) = Half::land(
            &lane,
            End::land(End::wait(ring).once::<Tag<3>, queue::Send>()),
        );
        assert_eq!(sent, Ok(2));
        assert!(front.join(tail, &lane).rest().is_empty());
    }
}

fn mount(run: Run) {
    let plan = common::Setup::plan::<4, 8, 2>();
    let mut room = common::Setup::room::<1, 4>();
    queue::Ring::<play::Engine>::mount(&plan, &mut room, run).expect("mount played ring");
}

#[test]
fn hidden() {
    mount(Run::Same(play::Net::new()));
}

#[test]
fn other() {
    use dope_test::Child;
    Child::new("wrong").dies("row of another lane");
}

#[test]
#[ignore = "child"]
fn wrong() {
    let _net = play::Net::new();
    mount(Run::Other);
}
