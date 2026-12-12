use crate::driver::settings::{claim, errors};

/// Startup-only typed composition of driver-resource claims.
pub trait Resource {
    type Domains: Default;

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim>;
}

impl Resource for () {
    type Domains = ();

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        Ok(needs)
    }
}

impl<R: Resource> Resource for Option<R> {
    type Domains = R::Domains;

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        match self {
            Some(tree) => tree.include_in(needs),
            None => Ok(needs),
        }
    }
}

impl<R: Resource + ?Sized> Resource for &R {
    type Domains = R::Domains;

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        (*self).include_in(needs)
    }
}

impl<A: Resource> Resource for (A,) {
    type Domains = (A::Domains,);

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        self.0.include_in(needs)
    }
}

impl<A: Resource, B: Resource> Resource for (A, B) {
    type Domains = (A::Domains, B::Domains);

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        let needs = self.0.include_in(needs)?;
        self.1.include_in(needs)
    }
}

impl<A: Resource, B: Resource, C: Resource> Resource for (A, B, C) {
    type Domains = (A::Domains, B::Domains, C::Domains);

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        let needs = self.0.include_in(needs)?;
        let needs = self.1.include_in(needs)?;
        self.2.include_in(needs)
    }
}

impl<A: Resource, B: Resource, C: Resource, D: Resource> Resource for (A, B, C, D) {
    type Domains = (A::Domains, B::Domains, C::Domains, D::Domains);

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        let needs = self.0.include_in(needs)?;
        let needs = self.1.include_in(needs)?;
        let needs = self.2.include_in(needs)?;
        self.3.include_in(needs)
    }
}

impl<A: Resource, B: Resource, C: Resource, D: Resource, E: Resource> Resource for (A, B, C, D, E) {
    type Domains = (A::Domains, B::Domains, C::Domains, D::Domains, E::Domains);

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        let needs = self.0.include_in(needs)?;
        let needs = self.1.include_in(needs)?;
        let needs = self.2.include_in(needs)?;
        let needs = self.3.include_in(needs)?;
        self.4.include_in(needs)
    }
}

impl<A: Resource, B: Resource, C: Resource, D: Resource, E: Resource, F: Resource> Resource
    for (A, B, C, D, E, F)
{
    type Domains = (
        A::Domains,
        B::Domains,
        C::Domains,
        D::Domains,
        E::Domains,
        F::Domains,
    );

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        let needs = self.0.include_in(needs)?;
        let needs = self.1.include_in(needs)?;
        let needs = self.2.include_in(needs)?;
        let needs = self.3.include_in(needs)?;
        let needs = self.4.include_in(needs)?;
        self.5.include_in(needs)
    }
}

impl<A: Resource, B: Resource, C: Resource, D: Resource, E: Resource, F: Resource, G: Resource>
    Resource for (A, B, C, D, E, F, G)
{
    type Domains = (
        A::Domains,
        B::Domains,
        C::Domains,
        D::Domains,
        E::Domains,
        F::Domains,
        G::Domains,
    );

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        let needs = self.0.include_in(needs)?;
        let needs = self.1.include_in(needs)?;
        let needs = self.2.include_in(needs)?;
        let needs = self.3.include_in(needs)?;
        let needs = self.4.include_in(needs)?;
        let needs = self.5.include_in(needs)?;
        self.6.include_in(needs)
    }
}

impl<
    A: Resource,
    B: Resource,
    C: Resource,
    D: Resource,
    E: Resource,
    F: Resource,
    G: Resource,
    H: Resource,
> Resource for (A, B, C, D, E, F, G, H)
{
    type Domains = (
        A::Domains,
        B::Domains,
        C::Domains,
        D::Domains,
        E::Domains,
        F::Domains,
        G::Domains,
        H::Domains,
    );

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        let needs = self.0.include_in(needs)?;
        let needs = self.1.include_in(needs)?;
        let needs = self.2.include_in(needs)?;
        let needs = self.3.include_in(needs)?;
        let needs = self.4.include_in(needs)?;
        let needs = self.5.include_in(needs)?;
        let needs = self.6.include_in(needs)?;
        self.7.include_in(needs)
    }
}
