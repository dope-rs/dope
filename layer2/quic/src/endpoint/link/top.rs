use crate::{
    app,
    endpoint::{link, link::spout},
};
use dope_manifold::{io, post};

/// the app's part of a connection, and what its streams are told and share
pub(super) struct Top<'a, 'd, A: app::App<'d>> {
    pub(super) app: &'a mut A,
    pub(super) hold: &'a mut app::Hold,
    pub(super) host: &'a mut A::Host,
    pub(super) pass: &'a io::Pass<'d>,
    pub(super) units: &'a mut io::Units,
    pub(super) is_short: bool,
}

impl<'a, 'd, A: app::App<'d>> Top<'a, 'd, A> {
    /// splits into the app's part and the output
    pub(super) fn split<I: post::Post<'d>>(
        core: &'a mut link::Core<'_, 'd, A, I>,
        window: &'a mut [u8],
    ) -> (Self, spout::Way<'a, 'd, A::Path, I>) {
        use crate::endpoint::net::Out;
        let wire = &mut *core.wire;
        let out = Out {
            net: &mut core.own.net,
            keys: &mut core.open.keys,
            all: core.all,
            now: wire.pass.now,
            mail: &mut wire.out,
        };
        let top = Self {
            app: &mut core.open.app,
            hold: &mut core.own.hold,
            host: core.host,
            pass: &wire.pass,
            units: &mut wire.units,
            is_short: core.room.is_short(A::TX),
        };
        (top, spout::Way { out, window })
    }
}
