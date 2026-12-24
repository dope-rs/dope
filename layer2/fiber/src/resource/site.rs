use crate::resource::{self, names};
use dope::random;
use o3::proof::region;

type Half<'a, 'd, P, const N: u8> = Site<'a, 'd, region::Graft<P, N>>;

/// what a resource is opened with
pub struct Site<'a, 'd, P> {
    pub at: u32,
    pub(super) names: Option<names::List>,
    pub share: dope_runtime::Share,
    pub gate: &'a crate::Gate<'d>,
    pub seed: &'a random::Seed,
    pub region: region::Sprout<'d, P>,
}

impl<'a, 'd, P> Site<'a, 'd, P> {
    pub fn new<R: resource::Resource>(
        share: dope_runtime::Share,
        gate: &'a crate::Gate<'d>,
        seed: &'a random::Seed,
        region: region::Sprout<'d, P>,
    ) -> Self {
        const {
            use crate::resource::names::MOST;
            assert!(
                !R::NAMES || R::POOLS <= MOST,
                "`Names` follows the names of 64 pools at most"
            );
        }
        Self {
            at: 0,
            names: R::NAMES.then(names::List::default),
            share,
            gate,
            seed,
            region,
        }
    }

    /// its own salt for each resource
    pub(crate) fn salt(&self) -> random::Salt {
        use dope::random::Domain;
        random::Salt::from_seed(self.seed, Domain::new(*b"resource", self.at.into()))
    }

    /// splits it for two resources, `count` places for the first
    pub(super) fn split(self, count: u32) -> (Half<'a, 'd, P, 0>, Half<'a, 'd, P, 1>) {
        let (left, right) = self.region.split();
        let one = Site {
            at: self.at,
            names: self.names.clone(),
            share: self.share,
            gate: self.gate,
            seed: self.seed,
            region: left,
        };
        let two = Site {
            at: self.at + count,
            names: self.names,
            share: self.share,
            gate: self.gate,
            seed: self.seed,
            region: right,
        };
        (one, two)
    }
}
