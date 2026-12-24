use crate::{name, wire};

/// most pointers in one name
const JUMPS: u8 = 16;

#[derive(Clone, Copy)]
pub(crate) struct Reader<'a> {
    pub(super) message: &'a [u8],
    pub(super) at: usize,
}

#[derive(Clone, Copy)]
pub(super) struct Record<'a> {
    pub(super) owner: usize,
    pub(super) kind: u16,
    pub(super) ttl: u32,
    pub(super) data: &'a [u8],
    pub(super) at: usize,
}

struct Labels<'a> {
    reader: Reader<'a>,
    floor: usize,
    left: usize,
    jumps: u8,
}

impl<'a> Reader<'a> {
    pub(super) fn flaw(self, why: wire::Why) -> wire::Flaw {
        wire::Flaw { at: self.at, why }
    }

    pub(super) fn skip(&mut self, count: usize) -> Result<&'a [u8], wire::Flaw> {
        let rest = &self.message[self.at..];
        let bytes = rest.get(..count).ok_or(self.flaw(wire::Why::Short))?;
        self.at += count;
        Ok(bytes)
    }

    pub(super) fn take<const N: usize>(&mut self) -> Result<[u8; N], wire::Flaw> {
        let rest = &self.message[self.at..];
        let bytes = rest.first_chunk().ok_or(self.flaw(wire::Why::Short))?;
        self.at += N;
        Ok(*bytes)
    }

    pub(super) fn record(&mut self) -> Result<Record<'a>, wire::Flaw> {
        let owner = self.name()?;
        let kind = match self.take()? {
            [high, low, 0, 1] => u16::from_be_bytes([high, low]),
            _ => 0,
        };
        let ttl = u32::from_be_bytes(self.take()?);
        let len = u16::from_be_bytes(self.take()?).into();
        Ok(Record {
            owner,
            kind,
            ttl: if ttl > i32::MAX as u32 { 0 } else { ttl },
            at: self.at,
            data: self.skip(len)?,
        })
    }

    fn label(&mut self) -> Result<name::Label, wire::Flaw> {
        let start = *self;
        let [first] = self.take()?;
        name::Label::read(first).ok_or(start.flaw(wire::Why::Label))
    }

    fn name(&mut self) -> Result<usize, wire::Flaw> {
        let owner = self.at;
        loop {
            match self.label()? {
                name::Label::End => return Ok(owner),
                name::Label::Run(count) => self.skip(count.into())?,
                name::Label::Pointer(_) => {
                    self.skip(1)?;
                    return Ok(owner);
                }
            };
        }
    }

    fn labels(self, at: usize) -> Labels<'a> {
        use crate::name::RUNS;
        Labels {
            reader: Self { at, ..self },
            floor: at,
            left: RUNS,
            jumps: JUMPS,
        }
    }

    pub(super) fn same(self, one: usize, other: usize) -> Result<bool, wire::Flaw> {
        let (mut one, mut other) = (self.labels(one), self.labels(other));
        loop {
            match (one.step()?, other.step()?) {
                (None, None) => return Ok(true),
                (Some(one), Some(other)) if one.eq_ignore_ascii_case(other) => {}
                _ => return Ok(false),
            }
        }
    }
}

impl<'a> Labels<'a> {
    fn step(&mut self) -> Result<Option<&'a [u8]>, wire::Flaw> {
        loop {
            let start = self.reader;
            match self.reader.label()? {
                name::Label::End => return Ok(None),
                name::Label::Run(count) => {
                    let count = usize::from(count);
                    let left = self.left.checked_sub(count + 1);
                    self.left = left.ok_or(start.flaw(wire::Why::Name))?;
                    return self.reader.skip(count).map(Some);
                }
                name::Label::Pointer(high) => {
                    let [low] = self.reader.take()?;
                    let to = u16::from_be_bytes([high, low]).into();
                    match self.jumps.checked_sub(1) {
                        Some(jumps) if to < self.floor => {
                            (self.floor, self.reader.at, self.jumps) = (to, to, jumps);
                        }
                        _ => return Err(start.flaw(wire::Why::Pointer)),
                    }
                }
            }
        }
    }
}
