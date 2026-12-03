use dope_core::driver::route::Identity;
use dope_manifold::network::wire;
use dope_manifold::network::wire::receive::{eof, mode};
use dope_manifold::network::wire::{failure, open, receive, send, terminal};
use wire::receive::reserve;

#[derive(Default)]
pub struct Clean<const EOF: bool = false>;

pub struct State {
    pub(crate) ended: bool,
}

impl State {
    fn finish<'d, const EOF: bool, E>(&mut self, end: terminal::Both<'_, 'd, E>) {
        if self.ended {
            drop(end);
            return;
        }
        self.ended = true;
        if EOF {
            end.eof();
        } else {
            end.terminal(terminal::Terminal::Clean);
        }
    }
}

pub struct Ingress<const EOF: bool>;

impl<const EOF: bool> receive::Policy<Clean<EOF>> for Ingress<EOF> {
    type Batch<'a> = std::option::IntoIter<&'a [u8]>;
    type Cursor<'w, 'd>
        = crate::common::Shared<'d>
    where
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, Clean<EOF>, mode::Disabled>
    where
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = reserve::Borrowed;
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = receive::publication::Raw;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Clean<EOF>>,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Clean<EOF>>>,
    ) -> Self::Batch<'input>
    where
        Clean<EOF>: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let output = Some(&*bytes).into_iter();
        txn.into_wire().finish::<EOF, _>(end);
        output
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Clean<EOF>>,
        bytes: crate::common::Received<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Clean<EOF>>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        Clean<EOF>: 'w,
        'd: 'w,
        'w: 'a,
    {
        let output = Some(receive::Chunk::from_raw(bytes.into()));
        txn.into_wire().finish::<EOF, _>(end);
        output
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w, const EOF: bool> open::Runtime<'w, 'd, Clean<EOF>, ID>
    for Clean<EOF>
{
    fn try_open(&mut self) -> Result<Option<(State, ())>, open::Error<'w, Clean<EOF>>> {
        Ok(Some((State { ended: false }, ())))
    }
}

impl<const EOF: bool> wire::Spec for Clean<EOF> {
    type Connection<'d, ID: Identity + 'd> = State;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = ();
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Self
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;

    type Bootstrap = Self;
    type Receive = Ingress<EOF>;
    type Reclaim = send::reclaim::OnComplete;
}
