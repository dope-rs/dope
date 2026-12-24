use dope::timer;

/// a cache that may have the answer at once
pub trait Hits<K>: Copy {
    type Out;

    fn hit(self, key: &K, now: timer::Tick) -> Option<Self::Out>;
}
