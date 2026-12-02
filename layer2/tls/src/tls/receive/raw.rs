use crate::state::{direct, staged};
use o3::base::num::bounded;
use o3::buffer::pool::owners;
use std::{mem::MaybeUninit, num};

use crate::tls::receive::stream::{Retained, Staged};
use dope::core::driver::route::Identity;
use dope::core::io::{recv, transfer};
use dope::manifold::network::wire;
use dope::manifold::network::wire::receive;
use o3::buffer::write::consume::{self, Consume};
use o3::buffer::{self, bytes, hold, pool, resident, storage};

impl<'w, 'd> Retained<'w, 'd> {
    pub(in crate::tls::receive) fn try_new(
        staged: Option<Staged<'w>>,
        plain: direct::source::Cursor<'d>,
    ) -> Result<Option<Self>, error::Error> {
        let staged = staged.filter(|chunk| !chunk.as_ref().is_empty());
        let body = plain.as_ref().len();
        let plain = (body != 0).then_some(plain);
        let stage = staged.as_ref().map_or(0, |chunk| chunk.as_ref().len());
        let len = bounded::Usize::<{ transfer::MAX_BYTES }>::ZERO
            .try_add(stage)
            .map_err(error::Error::Staged)?
            .try_add(body)
            .map_err(error::Error::Retained)?;
        if len.get() == 0 {
            return Ok(None);
        }
        let staged = staged.map(|chunk| {
            // SAFETY: the first addition admitted this stable owner's exact length within MAX_BYTES.
            bytes::bounded::Value::from_raw(unsafe { bytes::bounded::raw::Input::new(chunk) })
        });
        Ok(Some(Self {
            staged,
            plain,
            remaining: transfer::Len::from_count(len),
        }))
    }

    // `used` must be the exact byte count just consumed from this cursor's head.
    unsafe fn advance(&mut self, used: usize) {
        let left = self.remaining.into_raw() - used;
        // SAFETY: the consumed head prefix fit the admitted total, so left also fits MAX_BYTES.
        self.remaining = transfer::Len::from(unsafe { bounded::raw::U32::from_proven(left as u32) });
        if self
            .staged
            .as_ref()
            .is_some_and(|chunk| chunk.as_ref().is_empty())
        {
            self.staged = None;
        }
    }
}

impl Consume for Retained<'_, '_> {
    fn remaining(&self) -> usize {
        self.as_ref().len()
    }

    fn try_consume(&mut self, amount: usize) -> Result<(), consume::Error> {
        if let Some(staged) = &mut self.staged {
            staged.try_consume(amount)?;
        } else if let Some(plain) = &mut self.plain {
            plain.try_consume(amount)?;
        } else {
            return consume::Error::check(amount, 0);
        }
        // SAFETY: the selected head successfully consumed exactly amount.
        unsafe { self.advance(amount) };
        Ok(())
    }

    fn consume_max(&mut self, max: usize) -> usize {
        let used = if let Some(staged) = &mut self.staged {
            staged.consume_max(max)
        } else {
            self.plain
                .as_mut()
                .map_or(0, |plain| plain.consume_max(max))
        };
        // SAFETY: the selected head returned the count it consumed, or there was no head.
        unsafe { self.advance(used) };
        used
    }
}

// SAFETY: the admitted prefix, view and slice select the same exclusive head.
unsafe impl buffer::raw::Consume for Retained<'_, '_> {
    fn consume<const MAX: u32>(prefix: buffer::raw::Input<&mut Self, consume::scope::Prefix<MAX>>) {
        let (cursor, end) = prefix.into_parts();
        let used = end.count().get() as usize;
        if let Some(staged) = &mut cursor.staged {
            // SAFETY: a present staged owner is the exact current head.
            buffer::raw::Consume::consume(unsafe {
                buffer::raw::Input::from_parts(staged, end)
            });
        } else if let Some(plain) = &mut cursor.plain {
            // SAFETY: the current view is this cursor's authenticated plaintext suffix.
            buffer::raw::Consume::consume(unsafe { buffer::raw::Input::from_parts(plain, end) });
        }
        // SAFETY: End is positive and admitted against this exact head, so one
        // of the two retained owners consumed that prefix.
        unsafe { cursor.advance(used) };
    }
}

use crate::{
    error, state,
    tls::{
        self, endpoint,
        receive::{Batch, Transaction, release},
        roles,
    },
};
use dope::manifold::network::wire::terminal;

impl<R: roles::Protocol> receive::Policy<tls::Tls<R>> for tls::Tls<R> {
    type Batch<'a>
        = Batch<'a>
    where
        Self: 'a;
    type Cursor<'w, 'd>
        = Retained<'w, 'd>
    where
        Self: 'w,
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, tls::Tls<R>, receive::mode::Disabled>
    where
        Self: 'w,
        'd: 'w;
    type Publication = receive::publication::Decoded;
    type Eof = receive::eof::State;
    type Reserve = receive::reserve::Waiting<Self>;
    type Credit = receive::mode::Enabled;
    type Discard = receive::mode::Disabled;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        transaction: Transaction<'a, 'w, 'd, R, ID>,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Self>>,
    ) -> Self::Batch<'input>
    where
        Self: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let Transaction {
            wire,
            send,
            run,
            recv,
        } = transaction;
        let (staged::Output { chunk, control }, plain) = direct::Input::owned(wire, bytes, recv);
        let released = chunk.is_none();
        let output = Batch {
            owned: chunk,
            plain: plain.into_chunk(),
        };
        finish(wire, send, run, control, released, end);
        output
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        transaction: Transaction<'a, 'w, 'd, R, ID>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Self>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        Self: 'w,
        'd: 'w,
        'w: 'a,
    {
        let Transaction {
            wire,
            send,
            run,
            recv,
        } = transaction;
        let (
            staged::Output {
                chunk,
                control: mut result,
            },
            plain,
        ) = direct::Input::owned(wire, bytes, recv);
        let mut released = chunk.is_none();
        let output = match Retained::try_new(chunk, direct::source::Cursor::new(plain)) {
            Ok(output) => output,
            Err(cause) => {
                wire.failed = true;
                released = true;
                if result.is_ok() {
                    result = Err(cause);
                }
                None
            }
        };
        finish(wire, send, run, result, released, end);
        output.map(receive::Chunk::from_raw)
    }
}

impl<R: roles::Protocol> receive::eof::Eof<tls::Tls<R>> for tls::Tls<R> {
    fn eof<'w, 'd: 'w, ID: Identity + 'w>(
        wire: &mut tls::Connection<'w, R, ID>,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Self>>,
    ) where
        Self: 'w,
    {
        if let Err(cause) = wire.peer_eof() {
            end.terminal(terminal::Terminal::Failed(terminal::Error::from_cause(
                cause,
            )));
        }
    }
}

fn finish<'a, 'w, 'd: 'w, R: roles::Protocol + 'w, ID: Identity + 'w>(
    wire: &'a mut tls::Connection<'w, R, ID>,
    mut send: Option<tls::Buffered<'a, 'w>>,
    run: &'a mut endpoint::Runtime<'w, 'd, R, ID>,
    result: Result<(), crate::Error>,
    released: bool,
    end: terminal::Both<'_, 'd, terminal::Error<'w, tls::Tls<R>>>,
) where
    'w: 'a,
{
    let flushed = match send.as_mut() {
        Some(send) => state::drain(&mut wire.native, send.buffer_mut()),
        None => Ok(()),
    };
    let closed = wire.peer_closed;
    release(send, run, released);
    match result.and(flushed) {
        Ok(()) if closed => end.eof(),
        Ok(()) => {}
        Err(cause) => end.terminal(terminal::Terminal::Failed(terminal::Error::from_cause(
            cause,
        ))),
    }
}

const _: () = {
    use wire::receive::raw;

    impl<'a> Iterator for Batch<'a> {
        type Item =
            bytes::Source<'a, storage::Shared<Option<owners::Edge<owners::Plain, pool::Borrowed<'a>>>>>;

        fn next(&mut self) -> Option<Self::Item> {
            if let Some(owned) = self.owned.take() {
                return Some(bytes::Source::Owned(owned));
            }
            let plain = self.plain.take()?;
            Some(bytes::Source::Borrowed(plain))
        }

        fn size_hint(&self) -> (usize, Option<usize>) {
            let len = self.len();
            (len, Some(len))
        }
    }

    impl ExactSizeIterator for Batch<'_> {
        fn len(&self) -> usize {
            usize::from(self.owned.is_some()) + usize::from(self.plain.is_some())
        }
    }

    // SAFETY: next takes each of the two optional owners once; len counts those
    // same owners, and every yielded slice retains its authenticated lifetime.
    unsafe impl raw::Batch for Batch<'_> {
        const MAX_ITEMS: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(1);
    }
};

// SAFETY: each view exposes only the unchanged authenticated current head.
unsafe impl<'w, 'd> hold::raw::Retain<'d> for Retained<'w, 'd> {
    fn try_copy<T: From<storage::Owned<resident::Budget<'d>>>>(
        view: buffer::View<'_, Self>,
        budget: &resident::Budget<'d>,
        place: &mut MaybeUninit<T>,
    ) -> Result<(), hold::Error> {
        let source = view.source();
        if let Some(staged) = &source.staged {
            // SAFETY: the selected range belongs to this same staged head.
            let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, staged) };
            <bytes::bounded::Value<Staged<'w>> as hold::raw::Retain<'d>>::try_copy(
                view, budget, place,
            )
        } else if let Some(plain) = &source.plain {
            // SAFETY: the cursor's authenticated range is within this same backing.
            let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, plain.backing()) };
            <recv::Shared<'d> as hold::raw::Retain<'d>>::try_copy(view, budget, place)
        } else {
            place.write(T::from(storage::Owned::default()));
            Ok(())
        }
    }

    fn try_retain<T: From<storage::Shared<hold::Owner<'d>>> + From<storage::Owned<resident::Budget<'d>>>>(
        view: buffer::View<'_, Self>,
        budget: &resident::Budget<'d>,
        place: &mut MaybeUninit<T>,
    ) -> Result<(), hold::Error> {
        let source = view.source();
        if let Some(staged) = &source.staged {
            // SAFETY: the selected range belongs to this same staged head.
            let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, staged) };
            <bytes::bounded::Value<Staged<'w>> as hold::raw::Retain<'d>>::try_retain(
                view, budget, place,
            )
        } else if let Some(plain) = &source.plain {
            // SAFETY: the cursor's authenticated range is within this same backing.
            let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, plain.backing()) };
            <recv::Shared<'d> as hold::raw::Retain<'d>>::try_retain(view, budget, place)
        } else {
            place.write(T::from(storage::Shared::<hold::Owner<'_>>::EMPTY));
            Ok(())
        }
    }

    fn try_share<T: From<storage::Shared<hold::Owner<'d>>>>(
        view: buffer::View<'_, Self>,
        budget: &resident::Budget<'d>,
        limit: usize,
        place: &mut MaybeUninit<T>,
    ) -> Result<bool, hold::Error> {
        let source = view.source();
        if let Some(staged) = &source.staged {
            // SAFETY: the selected range belongs to this same staged head.
            let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, staged) };
            <bytes::bounded::Value<Staged<'w>> as hold::raw::Retain<'d>>::try_share(
                view, budget, limit, place,
            )
        } else if let Some(plain) = &source.plain {
            // SAFETY: the cursor's authenticated range is within this same backing.
            let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, plain.backing()) };
            <recv::Shared<'d> as hold::raw::Retain<'d>>::try_share(view, budget, limit, place)
        } else {
            Ok(false)
        }
    }
}
impl buffer::Residency for Retained<'_, '_> {
    fn resident(&self) -> usize {
        if let Some(staged) = &self.staged {
            buffer::Residency::resident(staged)
        } else {
            self.plain
                .as_ref()
                .map_or(0, |plain| buffer::Residency::resident(plain.backing()))
        }
    }
}
