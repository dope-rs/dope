use std::pin;

mod sealed;
pub(in crate::topology::lending::project) use sealed::Sealed;

pub trait Project<D>: Sealed<D> {
    fn shared(self: pin::Pin<&Self>) -> pin::Pin<&D>;

    fn exclusive(self: pin::Pin<&mut Self>) -> pin::Pin<&mut D>;
}

impl<D> Project<D> for D {
    fn shared(self: pin::Pin<&Self>) -> pin::Pin<&D> {
        self
    }

    fn exclusive(self: pin::Pin<&mut Self>) -> pin::Pin<&mut D> {
        self
    }
}

impl<D> Project<D> for pin::Pin<&mut D> {
    fn shared(self: pin::Pin<&Self>) -> pin::Pin<&D> {
        self.get_ref().as_ref()
    }

    fn exclusive(self: pin::Pin<&mut Self>) -> pin::Pin<&mut D> {
        self.get_mut().as_mut()
    }
}
