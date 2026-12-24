pub const SELF: &[u8] = b"\xc0\x0c";

#[derive(Clone)]
pub struct Answer {
    pub bytes: Vec<u8>,
}

fn question(kind: u8) -> Vec<u8> {
    let mut bytes = vec![0, kind, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0];
    bytes.extend(b"\x03api\x07example\0\0");
    bytes.extend([kind, 0, 1]);
    bytes
}

impl Answer {
    pub fn new(kind: u8) -> Self {
        Self::reply(question(kind), 0)
    }

    pub fn reply(mut bytes: Vec<u8>, code: u8) -> Self {
        bytes[2..4].copy_from_slice(&[0x81, 0x80 | code]);
        Self { bytes }
    }

    pub fn add(mut self, owner: &[u8], [kind, class]: [u8; 2], ttl: u32, data: &[u8]) -> Self {
        self.bytes[7] += 1;
        self.bytes.extend(owner);
        self.bytes.extend([0, kind, 0, class]);
        self.bytes.extend(ttl.to_be_bytes());
        self.bytes.extend((data.len() as u16).to_be_bytes());
        self.bytes.extend(data);
        self
    }

    pub fn four(self, owner: &[u8], ttl: u32, last: u8) -> Self {
        self.add(owner, [1, 1], ttl, &[10, 0, 0, last])
    }

    pub fn six(self, owner: &[u8], ttl: u32, last: u8) -> Self {
        let data = [0x20, 1, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, last];
        self.add(owner, [28, 1], ttl, &data)
    }

    pub fn alias(self, owner: &[u8], ttl: u32, name: &[u8]) -> Self {
        self.add(owner, [5, 1], ttl, name)
    }

    pub fn set(mut self, at: usize, byte: u8) -> Self {
        self.bytes[at] = byte;
        self
    }

    pub fn frame(&self) -> Vec<u8> {
        let mut frame = Vec::with_capacity(2 + self.bytes.len());
        frame.extend((self.bytes.len() as u16).to_be_bytes());
        frame.extend(&self.bytes);
        frame
    }

    pub fn part(kind: u8, ttl: u32, lasts: &[u8]) -> Vec<u8> {
        let answer = lasts
            .iter()
            .fold(Answer::new(kind), |answer, last| match kind {
                1 => answer.four(SELF, ttl, *last),
                _ => answer.six(SELF, ttl, *last),
            });
        answer.frame()
    }

    pub fn code(kind: u8, code: u8) -> Vec<u8> {
        Answer::reply(question(kind), code).frame()
    }
}
