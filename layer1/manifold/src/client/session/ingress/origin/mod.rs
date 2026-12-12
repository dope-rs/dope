use crate::client::session::ingress::{Admit, Bytes};
use o3::{base::cell::region, buffer::resident};

mod seal;

pub(crate) use seal::Seal;

pub trait Policy: Seal {
    type Domains: Default;
    type Seed<'d, P: resident::Payer>;
    type Input<'d, P: resident::Payer>;

    fn acquire<'d, P: resident::Payer>(
        bytes: Bytes,
        input: Self::Input<'d, P>,
        seed: Self::Seed<'d, P>,
        domains: &'d mut Self::Domains,
    ) -> Result<resident::Budget<'d, P>, resident::Reuse>;
}

pub struct Local;

pub struct External;

impl Seal for Local {}

impl Seal for External {}

impl Policy for Local {
    type Domains = resident::Domain;
    type Seed<'d, P: resident::Payer> = region::Seed<'d, P, ((),)>;
    type Input<'d, P: resident::Payer> = ();

    fn acquire<'d, P: resident::Payer>(
        bytes: Bytes,
        (): (),
        seed: Self::Seed<'d, P>,
        domain: &'d mut resident::Domain,
    ) -> Result<resident::Budget<'d, P>, resident::Reuse> {
        domain.try_budget(bytes.0, seed)
    }
}

impl Policy for External {
    type Domains = ();
    type Seed<'d, P: resident::Payer> = ();
    type Input<'d, P: resident::Payer> = Admit<'d, P>;

    fn acquire<'d, P: resident::Payer>(
        _: Bytes,
        input: Admit<'d, P>,
        (): (),
        _: &'d mut (),
    ) -> Result<resident::Budget<'d, P>, resident::Reuse> {
        Ok(input.0)
    }
}
