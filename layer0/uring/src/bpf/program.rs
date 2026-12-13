type Insn = [u8; 8];

const fn op(code: u8, regs: u8, off: i16, imm: i32) -> Insn {
    let [lo, hi] = off.to_le_bytes();
    let [a, b, c, d] = imm.to_le_bytes();
    [code, regs, lo, hi, a, b, c, d]
}

const fn mov(dst: u8, src: u8) -> Insn {
    op(0xbf, dst | src << 4, 0, 0)
}

const fn set(dst: u8, value: i32) -> Insn {
    op(0xb7, dst, 0, value)
}

const fn stack(off: i16, value: [u8; 4]) -> Insn {
    op(0x62, 10, off, i32::from_le_bytes(value))
}

const EXIT: Insn = op(0x95, 0, 0, 0);
const FIND: i32 = 167;
const CLOSE: i32 = 168;
const XCHG: i32 = 194;

pub(super) const LOOKUP: [Insn; 54] = {
    let names = [
        c"bpf_crypto_ctx_create",
        c"bpf_crypto_ctx_release",
        c"bpf_crypto_decrypt",
    ];
    let mut code = [EXIT; 54];
    code[0] = mov(6, 1);
    let mut i = 0;
    while i < names.len() {
        let name = names[i].to_bytes_with_nul();
        let mut bytes = [0; 24];
        bytes.split_at_mut(name.len()).0.copy_from_slice(name);
        let at = 1 + i * 16;
        let mut word = 0;
        while word < 6 {
            code[at + word] = stack(-24 + 4 * word as i16, bytes.as_chunks::<4>().0[word]);
            word += 1;
        }
        code.split_at_mut(at + 6)
            .1
            .split_at_mut(10)
            .0
            .copy_from_slice(&[
                mov(1, 10),
                op(0x07, 1, 0, -24),
                set(2, name.len() as i32),
                set(3, 12),
                set(4, 0),
                op(0x85, 0, 0, FIND),
                op(0xc5, 0, 49 - (at + 13) as i16, 0),
                op(0x63, 6, 4 * i as i16, 0),
                op(0x77, 0, 0, 32),
                op(0x55, 0, 50 - (at + 16) as i16, 0),
            ]);
        i += 1;
    }
    code[50] = mov(1, 0);
    code[51] = op(0x85, 0, 0, CLOSE);
    code[52] = set(0, -libc::EOPNOTSUPP);
    code
};

const PARAMS: [Insn; 55] = {
    let mut body = [[0; 8]; 55];
    body[0] = stack(-416, *b"skci");
    body[1] = stack(-412, *b"pher");
    body[2] = op(0x7a, 10, -408, 0);
    body[3] = stack(-400, *b"ecb(");
    body[4] = stack(-396, *b"aes)");
    let mut at = 5;
    while at < 20 {
        body[at] = op(0x7a, 10, -392 + (at as i16 - 5) * 8, 0);
        at += 1;
    }
    body[20] = op(0x79, 0x71, 0, 0);
    body[21] = op(0x7b, 0x1a, -272, 0);
    body[22] = op(0x79, 0x71, 8, 0);
    body[23] = op(0x7b, 0x1a, -264, 0);
    at = 24;
    while at < 54 {
        body[at] = op(0x7a, 10, -256 + (at as i16 - 24) * 8, 0);
        at += 1;
    }
    body[54] = op(0x7a, 10, -16, 16);
    body
};

pub(super) fn install(map: i32, create: i32, release: i32) -> [Insn; 85] {
    let mut code = [EXIT; 85];
    code[..12].copy_from_slice(&[
        op(0x61, 0x12, 16, 0),
        op(0x63, 0x2a, -4, 0),
        mov(7, 1),
        mov(2, 10),
        op(0x07, 2, 0, -4),
        op(0x18, 0x11, 0, map),
        [0; 8],
        op(0x85, 0, 0, 1),
        op(0x55, 0, 2, 0),
        set(0, -libc::EINVAL),
        EXIT,
        mov(6, 0),
    ]);
    code[12..67].copy_from_slice(&PARAMS);
    code[67..].copy_from_slice(&[
        stack(-4, [0; 4]),
        mov(1, 10),
        op(0x07, 1, 0, -416),
        set(2, 408),
        mov(3, 10),
        op(0x07, 3, 0, -4),
        op(0x85, 0x20, 0, create),
        op(0x55, 0, 2, 0),
        op(0x61, 0xa0, -4, 0),
        EXIT,
        mov(1, 6),
        mov(2, 0),
        op(0x85, 0, 0, XCHG),
        op(0x15, 0, 3, 0),
        mov(1, 0),
        op(0x85, 0x20, 0, release),
        set(0, 0),
        EXIT,
    ]);
    code
}
