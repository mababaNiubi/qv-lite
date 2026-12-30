"""Generate unused synthetic controls for the frozen research probe.

These inputs were added after the existing corpus exposed the near-raw
byte-plane opportunity. They are pipeline/robustness controls, not independent
field measurements or evidence about device prevalence.
"""
import math
import random
import struct
from pathlib import Path

OUT = Path(__file__).resolve().parent / "heldout"
BASE = 1_800_000_000_000_000_000
ROW = struct.Struct("<qIQ")
START = struct.Struct("<4sIQ")


def save(name, rows):
    path = OUT / f"{name}.bin"
    with path.open("wb") as f:
        f.write(START.pack(b"PAN1", len(rows), sum(len(values) for values in rows)))
        for i in range(len(rows)):
            tag = f"h{i:03d}".encode("ascii")
            f.write(struct.pack("<H", len(tag)) + tag)
        for sid, values in enumerate(rows):
            for j, word in enumerate(values):
                f.write(ROW.pack(BASE + j * 1_000_000_000, sid, word))


def bits(value):
    return struct.unpack("<Q", struct.pack("<d", value))[0]


def main():
    OUT.mkdir(exist_ok=True)
    rng = random.Random(903701)
    save("randbits", [[rng.getrandbits(64) for _ in range(16384)] for _ in range(16)])
    rng = random.Random(903702)
    save("wide_noise", [[bits(rng.uniform(-1e8, 1e8)) for _ in range(16384)] for _ in range(16)])
    rng = random.Random(903703)
    save("float32_noise", [[bits(struct.unpack("<f", struct.pack("<f", rng.random()))[0]) for _ in range(16384)] for _ in range(16)])
    rng = random.Random(903704)
    vals = []
    for _ in range(16):
        word = [(bits(round(rng.uniform(-100, 100), 2)) + (rng.randrange(3) - 1)) & ((1 << 64) - 1) for _ in range(16384)]
        vals.append(word)
    save("noisy_decimal", vals)
    rng = random.Random(903705)
    rows = []
    for sid in range(64):
        n = (257, 511, 1025, 2047)[sid % 4]
        if sid % 5 == 0:
            rows.append([rng.getrandbits(64) for _ in range(n)])
        elif sid % 5 == 1:
            rows.append([bits(round(rng.uniform(-1000, 1000), 2)) for _ in range(n)])
        elif sid % 5 == 2:
            rows.append([bits(math.sin(j / (13 + sid)) * 10 ** ((sid % 3) - 1)) for j in range(n)])
        elif sid % 5 == 3:
            rows.append([bits(struct.unpack("<f", struct.pack("<f", rng.gauss(20, 4)))[0]) for j in range(n)])
        else:
            rows.append([bits(float((j * (sid + 1)) % 997) / 100) for j in range(n)])
    save("mixed_shapes", rows)


if __name__ == "__main__":
    main()
