use dope::timer;

pub enum News<K> {
    Gone(K),
    Lost,
}

pub enum Read<M> {
    Found(Vec<u8>, timer::Span),
    Vacant(M),
    Away,
}

/// what may stand behind the cache of a worker
pub trait Behind<K> {
    type Keys;
    type Mark;

    /// whether changes are being received
    fn is_heard(keys: &Self::Keys) -> bool;

    fn news(keys: &Self::Keys) -> Option<News<K>>;

    /// one read at a time for a key; its answer has the changes heard so far, later ones are `news`
    fn read(keys: &Self::Keys, key: &K) -> impl crate::Op<Output = Read<Self::Mark>>;

    /// stores a text under its mark, unless the key has changed since
    fn fill(
        keys: &Self::Keys,
        mark: Self::Mark,
        bytes: &[u8],
        life: timer::Span,
    ) -> impl crate::Op<Output = ()>;
}

/// a store shared by all workers
pub trait Store<K>: Behind<K> {
    type Error;

    fn keys(self, name: &str) -> Self::Keys;

    fn remove(keys: &Self::Keys, key: &K) -> impl crate::Op<Output = Result<(), Self::Error>>;
}
