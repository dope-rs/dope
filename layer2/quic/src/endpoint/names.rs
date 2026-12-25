use crate::{
    app, endpoint,
    packet::{self, ids},
};
use dope::random;
use o3::{data::map, store::layout};

#[derive(Clone, Copy)]
enum Kin {
    Own,
    First,
    Token,
}

#[derive(Eq, PartialEq)]
struct Name(u64);

impl map::Coded for Name {
    fn code(&self) -> u64 {
        self.0
    }
}

/// finds the connection of an ID, a first packet or a reset token
pub(super) struct Names {
    map: map::Chart<Name, (u32, Kin)>,
    salt: random::Salt,
    root: random::Root,
    count: u64,
    pub(super) worker: endpoint::Worker,
    pub(super) reset: Option<endpoint::Reset>,
}

pub(super) struct Taken;

impl Names {
    const EACH: usize = 8;

    pub(super) fn new<const ROWS: u32>(
        worker: endpoint::Worker,
        reset: Option<endpoint::Reset>,
        seed: random::Seed,
    ) -> Result<Self, layout::Starved> {
        use dope::random::Domain;
        use o3::proof::{capacity::Probing, range::Fitted};
        const { assert!(ROWS > 0 && ROWS <= 1 << 24) }
        let most: Fitted<usize, Probing> = const {
            match Fitted::try_from(ROWS as usize * Self::EACH) {
                Ok(most) => most,
                Err(_) => panic!("more names than a map holds"),
            }
        };
        Ok(Self {
            map: map::Chart::new(most.fit())?,
            salt: random::Salt::from_seed(&seed, Domain::new(*b"quic map", 0)),
            root: random::Root::from_seed(&seed, Domain::new(*b"quic ids", 0)),
            count: 0,
            worker,
            reset,
        })
    }

    pub(super) fn random(&mut self) -> u64 {
        self.count += 1;
        self.root.word(self.count)
    }

    pub(super) fn fresh(&mut self) -> packet::Id {
        let random = self.random();
        self.worker.id(random)
    }

    pub(super) fn issue(&mut self, row: u32) -> Result<packet::Id, Taken> {
        loop {
            let id = self.fresh();
            match self.map.entry(Name(id.random())) {
                Ok(map::Entry::Vacant(gap)) => gap.insert((row, Kin::Own)),
                Ok(map::Entry::Occupied(_)) => continue,
                Err(_crowded) => return Err(Taken),
            };
            return Ok(id);
        }
    }

    pub(super) fn token(&mut self, id: packet::Id) -> [u8; 16] {
        match &self.reset {
            Some(reset) => reset.token(id),
            None => {
                let words = [self.random(), self.random()].map(u64::to_be_bytes);
                let mut token = [0; 16];
                token.copy_from_slice(words.as_flattened());
                token
            }
        }
    }

    pub(super) fn own(&self, id: packet::Id) -> Option<u32> {
        match self.map.seek(&Name(id.random())) {
            Some(&(row, Kin::Own)) if id == self.worker.id(id.random()) => Some(row),
            _ => None,
        }
    }

    pub(super) fn retire(&mut self, name: u64) {
        if let Some(held) = self.map.find(&Name(name)) {
            held.take();
        }
    }

    /// by which a guest is known before it has an ID of ours
    pub(super) fn tag(&self, path: &impl app::Path, id: &packet::Cid) -> u64 {
        let address = path.address().into_std();
        self.salt.hash(&(address, path.head(), id.as_ref()))
    }

    fn first(&self, path: &impl app::Path, id: &packet::Cid) -> Option<u32> {
        match self.map.seek(&Name(self.tag(path, id))) {
            Some(&(row, Kin::First)) => Some(row),
            _ => None,
        }
    }

    pub(super) fn find(&self, path: &impl app::Path, head: &packet::Head) -> Option<u32> {
        let to = match head {
            packet::Head::Short { id } => return self.own(*id),
            packet::Head::Long { to, .. }
            | packet::Head::Retry { to, .. }
            | packet::Head::Versions { to, .. } => to,
            packet::Head::Other { .. } => return None,
        };
        let id = to.as_ref().try_into().ok();
        id.and_then(|id| self.own(packet::Id::read(id)))
            .or_else(|| self.first(path, to))
    }

    pub(super) fn meet(
        &mut self,
        path: &impl app::Path,
        id: &packet::Cid,
        row: u32,
    ) -> Result<u64, Taken> {
        let tag = self.tag(path, id);
        self.put(tag, (row, Kin::First))?;
        Ok(tag)
    }

    fn put(&mut self, name: u64, place: (u32, Kin)) -> Result<(), Taken> {
        match self.map.entry(Name(name)) {
            Ok(map::Entry::Vacant(gap)) => gap.insert(place),
            Ok(map::Entry::Occupied(_)) | Err(_) => return Err(Taken),
        };
        Ok(())
    }

    pub(super) fn learn(&mut self, row: u32, peer: &ids::Peer) {
        for token in peer.tokens() {
            let _ = self.put(self.salt.hash(token), (row, Kin::Token));
        }
    }

    pub(super) fn forget(&mut self, peer: &ids::Peer) {
        for token in peer.tokens() {
            self.retire(self.salt.hash(token));
        }
    }

    pub(super) fn told(&self, token: &[u8; 16]) -> Option<u32> {
        match self.map.seek(&Name(self.salt.hash(token))) {
            Some(&(row, Kin::Token)) => Some(row),
            _ => None,
        }
    }
}
