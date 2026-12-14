mod fields;
mod members;
mod park;

use proc_macro2::TokenStream;

use crate::{Failure, app::Spec};

pub(crate) fn generate(
    spec: &Spec<'_>,
) -> Result<(TokenStream, TokenStream, Option<TokenStream>), Failure> {
    if !spec.coordinate && !spec.project {
        return Ok(Default::default());
    }
    let helper = spec.brand.ident(&format!("__{}Fields", spec.input.ident));
    let seal = spec.brand.ident("__coordinate_seal");
    let root = spec.brand.ident("root");
    let view = spec.brand.ident("__projection");
    let (fields, decl, values) = fields::emit(spec, &helper, &seal, &root, &view)?;
    let park = spec
        .coordinate
        .then(|| park::emit(spec, &helper, &view, &values));
    Ok((fields, decl, park))
}
