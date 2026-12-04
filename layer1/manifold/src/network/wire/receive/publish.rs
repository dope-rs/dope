pub trait Policy: Sized {
    type Receipt<R: Default>: Default;

    const OBSERVE: Option<Self>;

    fn observe<R: Default>(self, receipt: R) -> Self::Receipt<R>;

    fn publish<R: Default>(self, saved: Self::Receipt<R>) -> R;
}

pub struct Raw;
pub enum Decoded {}

impl Policy for Raw {
    type Receipt<R: Default> = R;

    const OBSERVE: Option<Self> = Some(Self);

    fn observe<R: Default>(self, receipt: R) -> R {
        receipt
    }

    fn publish<R: Default>(self, saved: R) -> R {
        saved
    }
}

impl Policy for Decoded {
    type Receipt<R: Default> = ();

    const OBSERVE: Option<Self> = None;

    fn observe<R: Default>(self, _: R) {
        match self {}
    }

    fn publish<R: Default>(self, (): ()) -> R {
        match self {}
    }
}
