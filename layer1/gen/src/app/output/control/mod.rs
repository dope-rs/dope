mod fields;
mod members;
mod park;

use proc_macro2::TokenStream;

use crate::{
    Failure,
    app::{Owner, Spec},
};

pub(crate) fn generate(
    spec: &Spec,
) -> Result<(TokenStream, TokenStream, Option<TokenStream>), Failure> {
    let project = spec.owners.iter().any(Owner::is_control);
    if !spec.coordinate && !project {
        return Ok(Default::default());
    }
    let helper = spec.brand.ident(&format!("__{}Fields", spec.name));
    let seal = spec.brand.ident("__coordinate_seal");
    let root = spec.brand.ident("root");
    let view = spec.brand.ident("__projection");
    let values = members::iter(spec).map(|member| member.initializer(spec, &view));
    let values = quote::quote!(#(#values,)* #root: #seal::new());
    let (fields, decl) = fields::emit(spec, &helper, &seal, &root, project, &view, &values)?;
    let park = spec
        .coordinate
        .then(|| park::emit(spec, &helper, &view, &values));
    Ok((fields, decl, park))
}
