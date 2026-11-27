mod options;

use syn::ext::IdentExt as _;

use crate::{
    Failure,
    app::{Owner, Spec, State},
    failure::App,
    manifold::{Brand, Inference},
};

/// Validates every field before classifying aggregate ownership failures.
pub(super) fn parse(mut input: syn::DeriveInput) -> Result<Spec, Failure> {
    use syn::{Data, Fields};

    use crate::manifold::attr;

    let source = quote::ToTokens::to_token_stream(&input);
    crate::receiver::Receiver::apply(&mut input);
    attr::check(&input.attrs)?;
    let (core, driver, coord, lending) = options::parse(&input.attrs)?;
    let data = match &input.data {
        Data::Struct(data) => data,
        Data::Enum(data) => {
            return Err(Failure::at(data.enum_token.span, App::Struct));
        }
        Data::Union(data) => {
            return Err(Failure::at(data.union_token.span, App::Struct));
        }
    };
    let named = match &data.fields {
        Fields::Named(named) => named,
        fields => {
            return Err(Failure::new(fields, App::Named));
        }
    };

    let brand = match driver {
        Some(lifetime) => Brand::explicit(&input.generics, &source, &lifetime)?,
        None => match Brand::infer(&input.generics, &source) {
            Inference::Selected(brand) => brand,
            Inference::Ambiguous => {
                return Err(Failure::new(&input.generics, App::DriverLifetime));
            }
        },
    };
    let mut owners = Vec::<Owner>::with_capacity(named.named.len());
    let mut states = Vec::new();
    let mut control = false;
    for field in &named.named {
        let visible = if let Some(state) = State::parse(field)? {
            states.push(state);
            true
        } else {
            let owner = Owner::parse(field)?;
            let visible = owner.is_control();
            control |= visible;
            owners.push(owner);
            visible
        };
        if coord
            && visible
            && field
                .ident
                .as_ref()
                .is_some_and(|name| name.unraw() == "step")
        {
            return Err(Failure::new(field, App::CoordinateStep));
        }
    }
    if !coord && control {
        return Err(Failure::new(&input.ident, App::ControlCoordinate));
    }
    if lending
        && (owners.len() != 2
            || owners
                .iter()
                .any(Owner::is_optional))
    {
        return Err(Failure::new(&input.ident, App::Lifecycle));
    }

    Ok(Spec {
        name: input.ident,
        generics: input.generics,
        owners,
        states,
        brand,
        coordinate: coord,
        lending,
        core,
    })
}
