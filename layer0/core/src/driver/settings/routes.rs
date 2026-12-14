use crate::driver::{
    route,
    settings::{RouteSpan, errors},
};

/// Words in one route set; its bit count equals the complete route namespace.
const WORDS: usize = 4;

/// The non-framework route identities owned by one component or topology.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Routes([u64; WORDS]);

impl Routes {
    pub const EMPTY: Self = Self([0; WORDS]);

    /// Builds the route set holding exactly one application identity.
    pub const fn singleton<T: route::App>() -> Self {
        Self::singleton_id(T::ID)
    }

    /// Builds a route set from a value-level ID for generated aggregates.
    pub const fn singleton_id(id: route::Id) -> Self {
        let mut words = [0; WORDS];
        let word = id.raw() as usize / u64::BITS as usize;
        let bit = id.raw() as usize % u64::BITS as usize;
        words[word] |= 1u64 << bit;
        Self(words)
    }

    #[must_use]
    pub const fn has_route(&self, route: route::Route) -> bool {
        let word = route.raw() as usize / u64::BITS as usize;
        let bit = route.raw() as usize % u64::BITS as usize;
        self.0[word] & (1u64 << bit) != 0
    }

    pub const fn span(self) -> Option<RouteSpan> {
        let mut first = 0;
        let mut end = 0;
        let mut count = 0;
        let mut word = 0;
        while word < WORDS {
            let bits = self.0[word];
            if bits != 0 {
                let base = word as u32 * u64::BITS;
                if count == 0 {
                    first = base + bits.trailing_zeros();
                }
                end = base + u64::BITS - bits.leading_zeros();
                count += bits.count_ones();
            }
            word += 1;
        }
        if count != 0 && end - first == count {
            Some(RouteSpan {
                first: first as u8,
                last: (end - 1) as u8,
            })
        } else {
            None
        }
    }

    pub(crate) fn try_add(&mut self, other: Self) -> Result<(), errors::Claim> {
        const { assert!(WORDS * (u64::BITS as usize) == route::CAPACITY) };
        for (word, (&owned, &incoming)) in self.0.iter().zip(&other.0).enumerate() {
            let overlap = owned & incoming;
            if overlap != 0 {
                let base = (word as u8) * (u64::BITS as u8);
                let route = route::Route::from_bits(base + overlap.trailing_zeros() as u8);
                if let Some(id) = route.app() {
                    return Err(errors::Claim::DuplicateRoute(id));
                }
            }
        }
        *self = self.join(other);
        Ok(())
    }

    /// Joins application route ownership as an idempotent set union.
    pub const fn join(self, other: Self) -> Self {
        Self([
            self.0[0] | other.0[0],
            self.0[1] | other.0[1],
            self.0[2] | other.0[2],
            self.0[3] | other.0[3],
        ])
    }

    pub const fn intersection(self, other: Self) -> Self {
        Self([
            self.0[0] & other.0[0],
            self.0[1] & other.0[1],
            self.0[2] & other.0[2],
            self.0[3] & other.0[3],
        ])
    }
}
