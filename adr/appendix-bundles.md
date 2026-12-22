# Appendix: Directory Bundles

> **This is an appendix, not a core protocol ADR.** Bundles are a
> publisher-side convenience for grouping multiple BLAKE3-content-addressed
> blobs into a single JSON manifest file. Nodes do not require bundle
> support: they deliver individual hashes. Alternative grouping
> mechanisms (tarballs and the like) remain valid for their own use
> cases.

**Status:** Accepted

## Context

[ADR 002](002-content-addressing.md#adr-002-content-addressing) makes the
network single-blob content-addressed, and leaves metadata and manifest
layers to applications. Multi-file publishing is one such layer. A
deterministic generator writes every manifest, so publishers never write a
bundle file by hand.

The deterministic output (see [Determinism](#determinism)) makes
single-hash distribution possible. A bundle file is bytes, so it has its own
BLAKE3 like any other blob. **Publishers announce a single bundle hash.**
Clients fetch the bundle blob first, parse it, then fetch every entry by
hash.

## Bundle JSON v1 schema

```json
{"version":1,"entries":[{"path":"a/b.txt","hash":"b3:abc...","size":12},{"path":"a/c.txt","hash":"b3:def...","size":34},{"path":"index.html","hash":"b3:123...","size":4096}]}
```

The top-level keys are `version` (integer, `1`) and `entries` (array), in
that order. Each entry's keys come in this order: `path` (string), `hash`
(string), `size` (integer). `path` and `hash` are required. The generator
always writes `size`. A reader treats `size` as optional. A reader ignores
any key it does not know.

- `path`: relative POSIX path (`/` separator on every platform), UTF-8.
  The generator stores a `path` exactly as the origin lists the file, byte
  for byte. It applies no Unicode normalization. Thus a `path` always
  equals the key of its file on the origin, and a composed `é` and a
  decomposed `é` are different paths. See
  [Path-safety rules](#path-safety-rules-creation-time-invariants).
- `hash`: `b3:` followed by the 64-character lowercase hex of the
  file's BLAKE3. See [Hash format](#hash-format).
- `size`: file size in bytes, unsigned 64-bit integer. On the read side it
  is declared, not proven. It sizes no store and plans no range. The first
  holder that serves the entry proves the true size
  ([ADR 005 § Bounded byte ranges](005-protocol.md#bounded-byte-ranges)),
  and the fetch works to the proven size. An entry whose proven size
  differs from `size` succeeds with a warning.

Each entry is one whole-file blob, which a node stores and serves under
`hash`.

## Hash format

Bundle entries use a `b3:<64-hex>` prefix on every hash. The prefix
makes the hash function explicit. This is a bundle-format convention. Wire
fields carry bare hex.

A reader accepts one form only, the form that the generator writes: `b3:`
followed by 64 lowercase hex characters. A reader checks `version` first.
Then it rejects a manifest when an entry hash has any other form. A `0x`
prefix, no prefix and an uppercase hex digit are each such a form. One bad
hash makes the whole manifest invalid, and the error names the entry. A
reader also rejects a manifest that breaks path rule 7 or 8.

## Path-safety rules (creation-time invariants)

The generator enforces every rule below. A reader re-validates rules 7 and
8, and rejects the whole manifest when either fails.

1. **Contain.** Every entry is a file that the listing of the origin
   root finds under `<folder>/`. The entry `path` is the path relative
   to the folder.
2. **No `..`, root, or current-directory components.** Each component
   of the relative path is a normal file name.
3. **No absolute paths.** This follows from rule 2.
4. **UTF-8 only.** A path with a non-UTF-8 component stops the run with an
   error. No lossy substitution occurs.
5. **Symlinks.** The directory walk does not follow symlinks and lists
   only regular files, so a symlink never enters a manifest.
6. **Directory state.** A folder that holds no file is an error. A
   folder that the listing cannot read completely is an error.
7. **Unique paths.** Two entries must not name one file. Two paths name
   one file when their keys are equal. The key of a path is its NFD form,
   mapped to lower case, then to upper case, then to lower case again, then
   put in NFC form.
8. **Portable segments.** Each segment of a path must name one file on
   every supported platform. A segment must not:
   - contain a control character (C0, DEL or C1).
   - contain a character that Windows reserves: `\ : * ? " < > |`.
   - end in `.` or a space.
   - have a Windows device name as its stem, the part before the first
     `.`: `CON`, `PRN`, `AUX`, `NUL`, `COM0` to `COM9`, `LPT0` to
     `LPT9`, or `COM` or `LPT` with a superscript `¹`, `²` or `³`, in any
     case.
   - have a stem that ends in `~` and digits after at least one other
     character, for example `LONGFI~1.TXT` (an 8.3 short name).

A pull of entries that a caller builds without rules 7 and 8 fails each
entry that breaks them.

## Determinism

The same input directory gives byte-identical bundle bytes, and thus the
same bundle BLAKE3. A publisher and an independent verifier that build the
bundle from the same source tree get the same hash. The rules:

- **Sort.** `entries` is sorted by the UTF-8 bytes of `path`, ascending.
- **Key order.** The top-level keys are `version`, then `entries`. The
  entry keys are `path`, then `hash`, then `size`.
- **Encoding.** UTF-8, no BOM.
- **No escape sequences.** A `path` is written as its raw UTF-8
  characters. The manifest contains no `\` escape sequence: a non-ASCII
  character is not written as `\uXXXX`, and `/` is not written as `\/`.
  Path rule 8 refuses each character that JSON can write only as an escape
  sequence (`"`, `\` and the control characters).
- **Stored paths.** A `path` has the bytes that the origin lists for the
  file. No normalization changes them.
- **Single-line compact.** No whitespace between tokens, no indentation,
  no internal newlines.
- **No trailing newline.** The last byte is the closing `}`.

Test vector: a folder that holds one file, `café/日本語.txt`, with the 5
bytes `hello`. The `é` is the one code point U+00E9. The manifest is these
bytes, with no trailing newline:

```json
{"version":1,"entries":[{"path":"café/日本語.txt","hash":"b3:ea8f163db38682925e4491c5e58d4bb3506ef8c14eb78a86e908c5624a67200f","size":5}]}
```

The BLAKE3 hash of the manifest is
`a611a0a5d15266038b6e5f9c26bc051c879a0c5eecd1c73c868dae7cb48eaabf`.

## Bundle as blob

Origins serve the bundle bytes as one regular blob. The bundle is leaf
data, not a manifest in the protocol sense.

## `decdn:` URIs

A `decdn:` URI is one string that names a blob, a whole bundle, or one
entry of a bundle.

```text
decdn:<hash>[/<path>][?ns=<id>]
```

| URI | Names |
|---|---|
| `decdn:<hash>` | the raw blob |
| `decdn:<hash>/` | the whole bundle whose manifest has this hash |
| `decdn:<hash>/<path>` | the manifest entry whose `path` is `<path>` |
| any of the above with `?ns=<id>` | the same, with a namespace routing hint |

- **`<hash>`** is the BLAKE3 hash as 64 hex characters. It has no `b3:`
  or `0x` prefix. A parser accepts uppercase hex. The canonical form is
  lowercase.
- **No `//`.** The URI has no authority part, the same as `magnet:` and
  `urn:`. A 64-character hash is longer than the 63-character limit of a
  DNS label, so it cannot be a host.
- **A trailing `/` marks a bundle.** The URI author knows if the hash is
  a bundle manifest. The client does not examine the content to decide,
  because a manifest is plain JSON and other JSON can look the same.
- **`<path>`** is the manifest entry's relative POSIX path. Each segment
  is percent-encoded as an RFC 3986 `pchar`. After decoding, the path
  obeys the [path-safety rules](#path-safety-rules-creation-time-invariants):
  it is relative, UTF-8, and has no empty, `.` or `..` segment. It
  matches exactly one manifest `path`, byte for byte, with no glob
  semantics.
- **`ns`** is the namespace id in decimal. It is a routing hint, not part
  of the identity ([ADR 002](002-content-addressing.md#adr-002-content-addressing)),
  so it is in the query and not in the path. No `ns` means no namespace.
  `ns=0` is an error. Any other query key is an error.

The URI is client-side syntax only. It resolves to the hash and the
`namespace_id` that the wire already carries. Nodes and the protocol do
not see it. A public gateway also serves a bundle at a namespace's own
host; the [namespace pointer](appendix-gateway.md#namespace-pointer) names
which bundle, above the URI and the protocol.

A URI with the wrong form gives a clear result:

- `decdn:<hash>/` on a blob that is not a manifest fails when the client
  parses the manifest.
- `decdn:<hash>/` or `decdn:<hash>/<path>` on a manifest with a bad hash
  fails. The error names the entry.
- `decdn:<hash>` on a manifest returns the manifest JSON bytes.

## Relationship to the protocol

- [ADR 002](002-content-addressing.md#adr-002-content-addressing) declares
  multi-file an application concern. This appendix is that concern, above
  the protocol. The network sees only the bundle blob and each entry blob,
  never the bundle's structure.
- Bundles are a file format, never on the wire, so the wire serialization
  rules of [ADR 005 § Serialization](005-protocol.md#serialization) do not
  apply. A new version changes `version`, and parsers dispatch on the
  literal integer.

## Non-Goals

- Signing, encryption, compression and nested bundles. The bundle BLAKE3
  invariant depends on none of them.
- A wire format. Bundles never ride an ALPN.

## Generation

`decdn origin bundle <root> <folder>` lists every file under `<folder>/`
in an origin root and writes the canonical manifest for it to
`<folder>/.decdn-bundle`, an ordinary file under the root. `decdn origin
index` then indexes it like any other file. A bundle never lists a file
named `.decdn-bundle`, at any depth, and never lists the `.decdn/` index.
Thus a second run over the same folder gives the same manifest, and the
manifest of an inner folder never enters the manifest of an outer one.

## Pull

A pull fetches the manifest blob by its hash, then every entry over the paid
`cdn/client/v1` path. `decdn:<hash>/<path>` keeps only the entry whose
`path` is `<path>`. A URI path that names no entry is an error.

- **Duplicate blobs are fetched once.** Entries that share a `hash` are
  fetched and paid for once. Every other destination gets the same bytes.
- **Concurrency and failover.** Each entry runs the acquire loop of
  [ADR 039](039-multi-source-parallel-fetch.md#adr-039-multi-source-parallel-fetch-scheduling-on-cdnclientv1).
  All entries of a pull, and the manifest fetch, share one holder health
  table, one progress clock and one
  [funding recovery](003-payments.md#funding-recovery) state. A holder that
  faults for one entry cools for every entry.
- **Output.** Writes are atomic and BLAKE3-verified, so a rerun skips
  present files. Each entry lands at its path under the output directory,
  resolved by the path-safety rules, and a path that escapes the output
  directory fails that entry.
