# Kaminari.Sazanami.Crypto

Cipher modes the BCL does not offer, built on its own primitives. Look here before writing a cipher mode or a key
stream of your own.

## Which one to use

| You need | Use |
|---|---|
| AES in counter mode (NIST SP 800-38A), as Parquet's modular encryption uses it | `AesCtr` (`Transform`) |

## AesCtr

* **`new AesCtr(key)`** takes a 16-, 24- or 32-byte AES key (another length is a `CryptographicException`). Dispose it.
* **`Transform(counter, input, output)`** encrypts or decrypts (the same transform) `input` into `output`, starting from
  the 16-byte counter block `counter`. The whole 128-bit block counts up, big-endian. `output` may be longer than
  `input`, and the same memory transforms in place.
* **Counters of the form `nonce(12) ‖ n`** with `n` at most 2, whose low 32 bits do not wrap, take the key stream of
  the platform's AES-GCM (`AesGcm`, its tag dropped): AES-GCM with a 96-bit IV encrypts with the counter blocks
  `IV ‖ 2`, `IV ‖ 3`, …, so the blocks before `IV ‖ 2` are encrypted one by one and the rest by `AesGcm`. Other
  counters, and platforms without AES-GCM, take batches of counter blocks through the block cipher. The output is the
  same either way.
* One thread at a time per instance.
