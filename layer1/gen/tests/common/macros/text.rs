use engine::core::{
    driver::{
        route::KeyTag,
        settings,
        settings::{claim, errors},
        storage,
    },
    o3::alloc::{self, StrExt},
};

pub struct Text<'a>(pub &'a str, pub u8);

impl storage::Plan for Text<'_> {
    type Output<'p, 'd>
        = (&'p str, u8)
    where
        Self: 'd,
        'd: 'p;
}

impl storage::Build for Text<'_> {
    type Owned<'d>
        = u8
    where
        Self: 'd;
    type Error = alloc::Exhausted;

    type Store<'d>
        = String
    where
        Self: 'd;

    fn try_store<'d>(&self) -> Result<(Self::Store<'d>, Self::Owned<'d>), Self::Error>
    where
        Self: 'd,
    {
        Ok((self.0.try_to_owned()?, self.1))
    }

    fn try_build<'p, 'd>(
        self,
        owned: Self::Owned<'d>,
        store: &'p mut Self::Store<'d>,
        _: storage::Context<'_, 'd>,
    ) -> Result<Self::Output<'p, 'd>, Self::Error>
    where
        Self: 'd,
        'd: 'p,
    {
        Ok((store.as_str(), owned))
    }
}

impl settings::Resource for Text<'_> {
    type Domains = ();

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        needs.include(claim::Claim::new(
            settings::Routes::singleton::<KeyTag<11>>(),
        ))
    }
}
