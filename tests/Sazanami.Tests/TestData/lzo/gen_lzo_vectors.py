"""LZO1X test vectors from liblzo2 (lzo1x_1 and lzo1x_999), each checked by lzo1x_decompress_safe.

Usage: python -I gen_lzo_vectors.py OUT_DIR (needs liblzo2.so.2)   → NN.raw, NN.1.lzo, NN.999.lzo
"""
import sys, os, ctypes, random
lib = ctypes.CDLL("liblzo2.so.2")
out = sys.argv[1]; os.makedirs(out, exist_ok=True)
R = random.Random(42)
work = ctypes.create_string_buffer(1 << 20)


def compress(fn, data):
    dst = ctypes.create_string_buffer(len(data) + len(data) // 16 + 64 + 3)
    n = ctypes.c_size_t(len(dst))
    rc = fn(data, ctypes.c_size_t(len(data)), dst, ctypes.byref(n), work)
    assert rc == 0, rc
    c = dst.raw[:n.value]
    back = ctypes.create_string_buffer(len(data) + 1)
    m = ctypes.c_size_t(len(back))
    assert lib.lzo1x_decompress_safe(c, ctypes.c_size_t(len(c)), back, ctypes.byref(m), None) == 0
    assert back.raw[:m.value] == data
    return c


def shape(i):
    n = R.choice([0, 1, 3, 17, 100, 1000, 4096, 20000, 40000])
    k = i % 6 if i % 6 != 5 or i == 5 else 4
    if k == 0: return bytes(R.getrandbits(8) for _ in range(n))
    if k == 1: return bytes(n)
    if k == 2:
        unit = bytes(R.getrandbits(8) for _ in range(R.randint(1, 40)))
        return (unit * (n // len(unit) + 1))[:n]
    if k == 3: return b"".join(R.randint(0, 1000).to_bytes(4, "little") for _ in range(n // 4))
    if k == 4:
        words = [b"alpha", b"beta", b"gamma", b"orc", b" ", b"category_07", b"x"]
        s = b""
        while len(s) < n: s += R.choice(words)
        return s[:n]
    # long runs and far matches: blocks repeated at distances beyond 16 and 48 KiB
    block = bytes(R.getrandbits(8) for _ in range(3000))
    filler = bytes(R.getrandbits(8) for _ in range(50000))
    return block + filler + block + bytes(300) + block


for i in range(24):
    data = shape(i)
    open(os.path.join(out, f"{i:02d}.raw"), "wb").write(data)
    open(os.path.join(out, f"{i:02d}.1.lzo"), "wb").write(compress(lib.lzo1x_1_compress, data))
    open(os.path.join(out, f"{i:02d}.999.lzo"), "wb").write(compress(lib.lzo1x_999_compress, data))
print("ok")
