use crate::stream;

/// the transport's state of a stream
pub struct Flow {
    pub(crate) come: stream::Come,
    pub(crate) go: stream::Go,
}

impl Default for Flow {
    fn default() -> Self {
        Self {
            come: stream::Come::new(0),
            go: stream::Go::new(None),
        }
    }
}

impl Flow {
    pub(crate) fn held(&self) -> usize {
        self.come.held() + self.go.held()
    }

    pub(crate) fn is_over(&self) -> bool {
        use crate::stream::End;
        self.go.end() == End::Over && (self.come.is_mute() || self.come.is_over())
    }
}
