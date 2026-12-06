use syn::parse;

use crate::failure;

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

impl From<Fiber> for failure::Kind {
    fn from(kind: Fiber) -> Self {
        Self::Fiber(kind)
    }
}
