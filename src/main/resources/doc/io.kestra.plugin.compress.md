# How to use the Compress plugin

Compress, decompress, archive, extract, encrypt, and decrypt files from Kestra flows.

## Tasks

`ArchiveCompress` creates an archive from a `from` source, a `fromDirectory` directory, or both — set `algorithm` to the archive format (`TAR`, `ZIP`, `JAR`, `AR`, or `CPIO`). `fromDirectory` archives a whole directory recursively, keeping relative paths: a namespace directory (`nsfile:///reports`, or `nsfile://my.namespace/reports` for another namespace), an internal storage directory (`kestra://...`), or a directory of the task working directory (e.g. `data`). Optionally set `compression` to also compress the archive (e.g. `GZIP` for `.tar.gz`). Note: `ARJ` and `DUMP` are supported for extraction only.

`ArchiveDecompress` extracts an archive — set `from` (a `kestra://` URI) and `algorithm`. Optionally set `compression` if the archive is also compressed. `ARJ` and `DUMP` are supported here but not for compression.

`FileCompress` compresses a single file — set `from` (a `kestra://` URI) and `compression` (required). Supported algorithms: `GZIP`, `BZIP2`, `XZ`, `ZSTD`, `LZMA`, `DEFLATE`, `LZ4FRAME`, `LZ4BLOCK`, `SNAPPYFRAME`, `Z`, and others. Note: `BROTLI`, `DEFLATE64`, and `SNAPPY` variants are decode-only.

`FileDecompress` decompresses a single file — set `from` and `compression`. Supports all algorithms including the decode-only ones.

`FileEncrypt` encrypts a file with AES-256: set `from` (a `kestra://` URI) and `password` (required; store it as a [secret](https://kestra.io/docs/concepts/secret)). Choose `keyDerivation` based on your compatibility and security needs:

- **AES-256-GCM (`ARGON2ID`, `PBKDF2_SHA512`, `SCRYPT`)**: authenticated encryption with integrity protection using the KESTRAENC file format. Recommended for all new data, with `ARGON2ID` recommended over PBKDF2 unless `openssl` must read the file.
- **AES-256-CBC (`PBKDF2_SHA256`, default)**: unauthenticated encryption provided only for `openssl enc` interoperability, because `openssl enc` cannot decrypt GCM output. Use `openssl enc -aes-256-cbc -pbkdf2 -iter 600000`, where `-iter` must be at least 100000 and equal `iterations`.

PBKDF2 enforces a minimum of 100000 `iterations` and defaults to 600000. Tune Argon2id with `argon2TimeCost`/`memory`/`parallelism` or Scrypt with `memory`/`parallelism`.

`FileDecrypt` decrypts a file produced by `FileEncrypt`: set `from` and `password`. The file format (OpenSSL AES-CBC or KESTRAENC AES-GCM) is detected automatically; for OpenSSL files, set `iterations` to match the value used at encrypt time.
