# Kaminari.Sazanami.Identifiers

Identifiers made by the kernel, and read from text. Look here before generating a time-ordered UUID of your own.

## Which one to use

| You need | Use |
|---|---|
| A UUID version 7 (RFC 9562 §5.7) for now | `Uuid7.New()` |
| A UUID version 7 for a given time | `Uuid7.At(time)` |
| UUIDs version 7 that ascend, many at once, into bytes | `Uuid7.Reserve(count)`, `Uuid7.Stamp(stamp, bytes)` |
| The time a UUID version 7 was made at | `Uuid7.TryTime(bytes)` |
| A `Guid` from UTF-8 text in any of its usual forms | `GuidText.TryParse` |
| The 16 big-endian bytes formats store, from UTF-8 text | `UuidText.TryParse` |

## Uuid7

* The first 48 bits are the Unix time in milliseconds, big-endian; the rest are random bits (`RandomNumberGenerator`),
  with the version and variant set.
* The `Guid` is built from the bytes in big-endian order, so its text form shows the time first.
* A time before the Unix epoch is an `ArgumentOutOfRangeException`.
* It stands in for `Guid.CreateVersion7`, which the libraries' .NET 8 target does not have.
