use syn::{parse, spanned::Spanned};

use proc_macro2::Span;

pub(crate) enum Fiber {
    Driver,
    Arrow,
    Body,
    Modifier,
    Move,
    AsyncFn,
    ArgumentCapture,
    MacroAwait,
    Expressions,
    Matches,
    Vec,
    AsyncScope,
    Pin,
    MacroControl,
    Attribute,
}

impl Fiber {
    pub(crate) fn read<T: parse::Parse>(self, input: parse::ParseStream<'_>) -> syn::Result<T> {
        input.parse().map_err(|source| {
            let mut error = syn::Error::new(source.span(), self.code());
            error.combine(source);
            error
        })
    }

    pub(super) fn code(&self) -> &str {
        match self {
            Self::Driver => "DopeFiberDriver",
            Self::Arrow => "DopeFiberArrow",
            Self::Body => "DopeFiberBody",
            Self::Modifier => "DopeFiberModifier",
            Self::Move => "DopeFiberMove",
            Self::AsyncFn => "DopeFiberAsyncFn",
            Self::ArgumentCapture => "DopeFiberArgumentCapture",
            Self::MacroAwait => "DopeFiberMacroAwait",
            Self::Expressions => "DopeFiberExpressions",
            Self::Matches => "DopeFiberMatches",
            Self::Vec => "DopeFiberVec",
            Self::AsyncScope => "DopeFiberAsyncScope",
            Self::Pin => "DopeFiberPin",
            Self::MacroControl => "DopeFiberMacroControl",
            Self::Attribute => "DopeFiberAttribute",
        }
    }
}

pub(crate) enum Failure {
    Rule { span: Span, kind: Fiber },
    Syntax { source: syn::Error, kind: Fiber },
}

impl Failure {
    pub(crate) fn new(source: &impl Spanned, kind: Fiber) -> Self {
        Self::Rule {
            span: source.span(),
            kind,
        }
    }

    pub(crate) fn emit(self) -> proc_macro::TokenStream {
        let (span, kind, syntax) = match self {
            Self::Rule { span, kind } => (span, kind, None),
            Self::Syntax { source, kind } => {
                (source.span(), kind, Some(source.into_compile_error()))
            }
        };
        let code = kind.code();
        let mut tokens = quote::quote_spanned!(span=> ::core::compile_error!(#code););
        tokens.extend(syntax);
        tokens.into()
    }
}
