# Kaminari.Seseragi.Files.Parquet.Encryption

Parquet modular encryption (Encryption.md): the decryption of a file being read and the encryption of a file being
written, module by module. The public options are `ParquetDecryptionOptions` and `ParquetEncryptionOptions` in the
parent folder; everything here is internal.

## What is supported

* **Algorithms**: `AES_GCM_V1` (every module with AES-GCM) and `AES_GCM_CTR_V1` (page bodies with AES-CTR, other
  modules with AES-GCM); 16-, 24- and 32-byte keys given directly (keys wrapped by a KMS are not unwrapped).
* **Keys**: uniform (the footer key for every column), or by column, each column named by its dot-separated Parquet
  path; columns without a key are written in plain.
* **Footers**: encrypted (a `PARE` file: the `FileCryptoMetaData`, then the footer as an encrypted module), or a
  plaintext footer signed with the footer key (a nonce and the AES-GCM tag of the footer after it), from which the
  statistics of encrypted columns are left out.
* **AAD**: the file's AAD is the AAD prefix (stored in the file, or supplied by the reader) and a random 8-byte file
  id; each module's AAD adds its type and the row group, column and page ordinals that name it (16 bits each).
* **Modules**: the footer, column metadata, page headers and pages, column and offset indexes, Bloom filter headers and
  bitsets. Each is stored as a 4-byte length, a random 12-byte nonce, the ciphertext and (AES-GCM) a 16-byte tag.

## Reading

`FileDecryptor.Create` checks the algorithm and the AAD prefix (one supplied must match one stored) and takes the keys.
It decrypts an encrypted footer, verifies a plaintext footer's signature (when the footer key is given and the
options ask), and puts the decrypted metadata of columns encrypted with their own key into the footer when their key
is given. Each reader of a column chunk takes a `ColumnDecryptor` of its own (`ForChunk`, or `TryForChunk` where a
missing key leaves the column out); `Fork` gives another thread its own. A chunk whose key was not given, a wrong key
or AAD prefix, or a module that does not authenticate is a `ParquetFormatException` naming the column and what to
give. AES-CTR comes from Sazanami's `Crypto/AesCtr`; AES-GCM is the BCL's.

## Writing

`FileEncryptor.Create` checks the keys (a column key must name exactly one leaf; the error lists the leaves under the
same top-level column) and draws the file id. It says which columns are encrypted (`Encrypts`), what each column's
`crypto_metadata` is, whether its metadata goes encrypted into `encrypted_column_metadata`, and seals or signs the
footer (`WriteStoredFooter`). A `ColumnEncryptor` per column chunk seals its modules, a page in place where the writer
compressed it after `ModuleSeal.Prefix` bytes.

## The files

| File | What it holds |
|---|---|
| `FileDecryptor.cs` | `FileDecryptor`, `ColumnCipher` (what a chunk's decryptor and encryptor share: keys, AES instances, the chunk's AAD buffer), `ColumnDecryptor`, `ModuleCipher` (a module's stored length checked, AES-GCM and AES-CTR decryption, AADs, key checks, the AES-CTR counter block), `ParquetModule` (the module types) |
| `FileEncryptor.cs` | `FileEncryptor`, `ColumnEncryptor`, `ModuleSeal` (modules written with a random nonce) |
