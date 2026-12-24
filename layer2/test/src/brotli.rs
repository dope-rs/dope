use std::{collections, io};

const FRESH: [u32; 24] = [
    0, 0, 0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 7, 8, 9, 10, 12, 14, 24,
];
const COPY: [u32; 24] = [
    0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 7, 8, 9, 10, 24,
];

/// a small Brotli decoder: raw blocks, then one compressed or empty
pub struct Brotli<'a> {
    bytes: &'a [u8],
    at: usize,
}

struct Tree(collections::HashMap<(u8, u32), usize>);

impl<'a> Brotli<'a> {
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, at: 0 }
    }

    pub fn text(mut self) -> io::Result<Vec<u8>> {
        let mut text = Vec::new();
        self.is(1, 0)?;
        loop {
            let is_last = self.take(1)? == 1;
            if is_last && self.take(1)? == 1 {
                break;
            }
            self.is(2, 0)?;
            let size = self.take(16)? + 1;
            if is_last {
                self.unpack(size, &mut text)?;
                break;
            }
            self.is(1, 1)?;
            let from = self.at.div_ceil(8);
            text.extend(valid(self.bytes.get(from..from + size))?);
            self.at = (from + size) * 8;
        }
        valid((self.at.div_ceil(8) == self.bytes.len()).then_some(text))
    }

    fn unpack(&mut self, size: usize, text: &mut Vec<u8>) -> io::Result<()> {
        for _ in 0..3 {
            self.is(1, 0)?;
        }
        self.is(6, 0)?;
        let mode = self.take(2)?;
        let (trees, map) = self.map(64)?;
        valid((trees == 1 || mode == 1).then_some(()))?;
        self.is(1, 0)?;
        let texts: io::Result<Vec<_>> = (0..trees).map(|_tree| self.tree(256)).collect();
        let (texts, words, backs) = (texts?, self.tree(704)?, self.tree(64)?);
        let (end, mut ring) = (text.len() + size, [4, 11, 15, 16]);
        while text.len() < end {
            const CELLS: [(usize, usize); 11] = [
                (0, 0),
                (0, 8),
                (0, 0),
                (0, 8),
                (8, 0),
                (8, 8),
                (0, 16),
                (16, 0),
                (8, 16),
                (16, 8),
                (16, 16),
            ];
            let word = self.letter(&words)?;
            let (fresh, copy) = CELLS[word >> 6];
            let fresh = self.size(&FRESH, fresh + (word >> 3 & 7), 0)?;
            let copy = self.size(&COPY, copy + (word & 7), 2)?;
            for _ in 0..fresh {
                let kind = text.last().map_or(0, |last| usize::from(last >> 2));
                text.push(self.letter(&texts[map[kind]])? as u8);
            }
            if text.len() >= end {
                break;
            }
            let code = if word < 128 { 0 } else { self.letter(&backs)? };
            let back = self.back(code, &ring)?;
            if code != 0 {
                ring = [back, ring[0], ring[1], ring[2]];
            }
            let near = (back <= (1 << 16) - 16).then_some(back);
            let from = valid(near.and_then(|back| text.len().checked_sub(back)))?;
            for at in from..from + copy {
                text.push(text[at]);
            }
        }
        valid((text.len() == end).then_some(()))
    }

    fn back(&mut self, code: usize, ring: &[usize; 4]) -> io::Result<usize> {
        let (last, step) = match code {
            0..4 => return Ok(ring[code]),
            4..10 => (ring[0], code - 4),
            10..16 => (ring[1], code - 10),
            _ => {
                let width = code as u32 / 2 - 7;
                return Ok(((2 + code % 2) << width) - 3 + self.take(width)?);
            }
        };
        match step % 2 {
            0 => valid(last.checked_sub(step / 2 + 1)),
            _ => Ok(last + step / 2 + 1),
        }
    }

    fn map(&mut self, count: usize) -> io::Result<(usize, Vec<usize>)> {
        let mut trees = 1;
        if self.take(1)? == 1 {
            let width = self.take(3)? as u32;
            trees += (1 << width) + self.take(width)?;
        }
        if trees == 1 {
            return Ok((1, vec![0; count]));
        }
        let mut runs = 0;
        if self.take(1)? == 1 {
            runs = self.take(4)? + 1;
        }
        let tree = self.tree(trees + runs)?;
        let mut map = Vec::new();
        while map.len() < count {
            match self.letter(&tree)? {
                0 => map.push(0),
                run if run <= runs => {
                    let more = self.take(run as u32)?;
                    map.extend(vec![0; (1 << run) + more]);
                }
                tree => map.push(tree - runs),
            }
        }
        self.is(1, 0)?;
        valid((map.len() == count).then_some((trees, map)))
    }

    fn tree(&mut self, count: usize) -> io::Result<Tree> {
        let skip = self.take(2)?;
        if skip != 1 {
            return self.lengths(skip, count);
        }
        let named = self.take(2)? + 1;
        let width = (count - 1).ilog2() + 1;
        let names: io::Result<Vec<_>> = (0..named).map(|_name| self.take(width)).collect();
        let sizes: &[u8] = match named {
            1 => &[0],
            2 => &[1, 1],
            3 => &[1, 2, 2],
            _ if self.take(1)? == 0 => &[2, 2, 2, 2],
            _ => &[1, 2, 3, 3],
        };
        let mut all = vec![None; count];
        for (name, size) in names?.into_iter().zip(sizes) {
            *valid(all.get_mut(name))? = Some(*size);
        }
        Ok(Tree::new(&all))
    }

    fn lengths(&mut self, skip: usize, count: usize) -> io::Result<Tree> {
        const ORDER: [usize; 18] = [1, 2, 3, 4, 0, 5, 17, 6, 16, 7, 8, 9, 10, 11, 12, 13, 14, 15];
        let (mut sizes, mut space) = ([None; 18], 32);
        for symbol in &ORDER[skip..] {
            if space <= 0 {
                break;
            }
            let size = match self.take(2)? {
                0 => continue,
                1 => 4,
                2 => 3,
                _ if self.take(1)? == 0 => 2,
                _ if self.take(1)? == 0 => 1,
                _ => 5,
            };
            sizes[*symbol] = Some(size);
            space -= 32 >> size;
        }
        let mut named = sizes.iter_mut().flatten();
        if let (Some(only), None) = (named.next(), named.next()) {
            *only = 0;
        } else {
            valid((space == 0).then_some(()))?;
        }
        let short = Tree::new(&sizes);
        let (mut all, mut space) = (Vec::new(), 1 << 15);
        let (mut before, mut again, mut kind) = (8, 0, 0);
        while all.len() < count && space > 0 {
            let symbol = self.letter(&short)?;
            if symbol != kind || symbol < 16 {
                (kind, again) = (symbol, 0);
            }
            let (size, more) = match symbol {
                0 => (0, 1),
                1..16 => {
                    before = symbol as u8;
                    (before, 1)
                }
                _ => {
                    let (old, width) = (again, symbol as u32 - 14);
                    again = (old.max(2) - 2) << width;
                    again += self.take(width)? + 3;
                    (if symbol == 16 { before } else { 0 }, again - old)
                }
            };
            all.extend(vec![(size != 0).then_some(size); more]);
            if size != 0 {
                space -= (more << (15 - size)) as i32;
            }
        }
        valid((space == 0 && all.len() <= count).then(|| Tree::new(&all)))
    }

    fn size(&mut self, widths: &[u32; 24], code: usize, first: usize) -> io::Result<usize> {
        let from: usize = widths[..code].iter().map(|width| 1 << width).sum();
        Ok(first + from + self.take(widths[code])?)
    }

    fn letter(&mut self, tree: &Tree) -> io::Result<usize> {
        let mut code = 0;
        for size in 0..16 {
            if let Some(symbol) = tree.0.get(&(size, code)) {
                return Ok(*symbol);
            }
            code = code << 1 | self.take(1)? as u32;
        }
        valid(None)
    }

    fn is(&mut self, count: u32, want: usize) -> io::Result<()> {
        valid((self.take(count)? == want).then_some(()))
    }

    fn take(&mut self, count: u32) -> io::Result<usize> {
        let mut word = 0;
        for shift in 0..count {
            let byte = valid(self.bytes.get(self.at / 8))?;
            word |= usize::from(byte >> (self.at % 8) & 1) << shift;
            self.at += 1;
        }
        Ok(word)
    }
}

impl Tree {
    fn new(sizes: &[Option<u8>]) -> Self {
        let (mut codes, mut next) = (collections::HashMap::new(), 0);
        for size in 0..16 {
            next <<= 1;
            for symbol in (0..sizes.len()).filter(|at| sizes[*at] == Some(size)) {
                codes.insert((size, next), symbol);
                next += 1;
            }
        }
        Self(codes)
    }
}

fn valid<T>(found: Option<T>) -> io::Result<T> {
    use std::io::ErrorKind;
    found.ok_or(ErrorKind::InvalidData.into())
}
