# Changelog

All notable, user-visible changes to konserve-s3 are documented here.

## Unreleased

### Added
- **Conditional deletes (`k/dissoc` with `:expected-revision`), JVM and
  ClojureScript.** The delete carries `If-Match` with the object's ETag.
  `konserve.gc/sweep!` uses it: a key rewritten after it was listed is kept, and each
  key with a revision is deleted on its own (a `GET` and a `DELETE`) instead of in a
  batch. Offered on Amazon S3; other services may ignore the header on a `DELETE`
  (MinIO does), so there it needs `:conditional-delete? true` in the spec. Requires
  konserve `0.9.429`.
- **Secret-wrapped S3 credentials on the JVM and in ClojureScript.**
  `:access-key`, `:secret`, and `:session-token` accept `konserve.secret/secret`,
  `konserve.secret/ref`, and plain strings with Konserve 0.9.417.
  JVM clients resolve references when the AWS SDK requests credentials.
  ClojureScript resolves them when the client is built.
- **Paged GC sweeps and batch deletion (JVM).** With konserve 0.9.407,
  `konserve.gc/sweep!` lists an S3 store one ListObjectsV2 page (`:page-size`,
  at most 1000) at a time instead of all at once, and deletes through
  DeleteObjects, up to 1000 objects a request, instead of one `DELETE` per key.
  Every requested key is reported deleted or failed; absent keys count as
  deleted, per-object failures are reported, only transient ones are retried.
  Not atomic. ClojureScript keeps per-key deletion and the full listing.
- **Read-miss-safe reads (single `GET`, no `HEAD`).** The S3 backing implements
  konserve's `PReadMissSafe` and its `-read-header` throws
  `store-key-not-found-ex` on an absent object. On a konserve that supports the
  marker, a read is a single `GET` (the redundant `HEAD` existence probe is
  dropped), and read-modify-write ops (`update-in` / `assoc-in` / `bassoc`) skip
  the `HEAD` too — a hit goes from `HEAD` + `GET` + `PUT` to `GET` + `PUT`.
  Requires konserve with `PReadMissSafe` (older konserve simply keeps the probe).
- **`dissoc` with `:ignore-existence? true` skips the `HEAD`.** `DeleteObject` is
  idempotent, so a caller that does not need the existed?/false-for-missing return
  can delete in a single request. konserve-s3 is single-key, so konserve's GC
  sweep takes this path — each dead-object delete is one `DELETE` instead of
  `HEAD` + `DELETE`. The default `dissoc` still probes to honour the contract.
- **`with-io-stats` now covers `LIST`.** `ListObjectsV2` was the one S3 op that
  went unmeasured, so `:list` is a new entry in the summary — `:n`, `:total-ms`,
  `:p50-ms`, `:p99-ms` — and it additionally records `:items`, the objects the
  responses carried. A listing scoped to one store and a whole-bucket one can both
  be a single request while differing by orders of magnitude in what they
  transfer, so the request count alone cannot show a listing that is not scoped to
  its store.

### Changed
- **AWS SDK 2.29 → 2.59, with checksums only where required.** Since SDK 2.30
  every request that can carry a checksum gets a CRC, and uploads go out as
  `aws-chunked`, which many S3-compatible endpoints reject (older MinIO, Ceph,
  Cloudflare R2, Exoscale SOS). konserve-s3 now sets the request and response
  checksum policies to `WHEN_REQUIRED`, the pre-2.30 behaviour.
  `:request-checksum-calculation` and `:response-checksum-validation`
  (`:when-required` | `:when-supported`) opt back in. `:legacy-md5? true` sends `Content-MD5`
  instead of a CRC32 where an operation requires a checksum (DeleteObjects), for
  endpoints that insist on it.
- **X-Ray is no longer a dependency.** `aws-xray-recorder-sdk-aws-sdk-v2` put AWS
  SDK v1, Jackson 2.12 and ion-java 1.0.2 on every consumer's classpath.
  `:x-ray? true` still works once you add that artifact yourself; without it the
  store refuses to connect with `:konserve-s3/xray-unavailable`, as before.
- **S3 is in-place only; `{:config {:in-place? false}}` is now ignored, with a
  warning.** Rename mode writes to `<store-key>.<uuid>.new` and then "moves" it
  over the target, which on S3 is `CopyObject` + `DeleteObject`: two extra requests
  per write, no atomicity gained (a `PUT` already replaces the object atomically),
  and no fencing possible — the `If-Match` token belongs to the target's key, so
  every `:expected-revision` write in rename mode was refused, with an error that
  blamed a missing ETag. A caller who set it got a slower store with the guarantee
  silently gone. Both backends.
- **README: the "Optimistic Locking" section described a design that no longer
  exists.** It promised that `{:optimistic-locking-retries n}` made concurrent
  `update-in` converge through implicit ETags and automatic retry. That option is
  read by nothing since #18 replaced it — fencing is now something the caller
  asks for with `:expected-revision` and retries from a re-read revision — so the
  section is rewritten around the current API, its guarantees, and its limits.

### Fixed
- **`delete-store` left konserve's fenced-write lock sidecar behind.** konserve's
  `.cas` sidecar (`konserve.impl.defaults/cas-lock-suffix`, konserve 0.9.376+) is
  permanent, and its `internal-artifact?` requires a backend that filters
  enumeration itself — this one does — to recognise the suffix. `store-file?` did
  not, so such an object would survive `-delete-store`: a store reporting itself
  deleted with one object per fenced key still in the bucket. Not reachable in any
  released version (konserve only takes the sidecar when the backing does not
  declare `PSelfConditionalWrite`, and both backends have declared it since the
  same release that first pinned a konserve with `.cas`), so this closes it before
  it can be opened — by dropping that declaration, or by wrapping the backing in
  one that does not re-declare it. `data-key?` still excludes the sidecar: it is
  konserve's bookkeeping, not a key.
- **A conditional write could adopt a foreign ETag and overwrite a newer value.**
  A fenced write (`:expected-revision`) is a two-step compare-and-set: konserve's
  `check-revision!` compares the revision it read, and this backing's `If-Match`
  closes the window between that read and the `PUT`. But konserve's `update-blob*`
  writes through a blob it creates itself, so the blob that read the object is not
  the blob that PUTs it, and the `If-Match` token travelled through the
  store-wide `etag-cache` — which `-read-header` filled on **every** read. A
  `keys` listing (which reads every blob in the store) landing between a fenced
  write's revision check and its `PUT` therefore replaced that write's
  precondition with the ETag of the value it was about to clobber: the stale write
  satisfied `If-Match`, reported success, and the newer value was lost. Without
  the intervening listing the same write was correctly rejected, so the guarantee
  held or not depending on unrelated traffic on the same handle. Reported against
  0.1.42 on SeaweedFS; the mechanism is client-side and reproduces on MinIO.
  Now `-read-header` publishes a token only for a fenced operation, tagged with
  the revision it fenced on, and `-sync` consumes an entry only when that tag
  matches its own `:expected-revision` — so a write can only fence against the
  object its own checked read observed, and refuses (rather than silently
  widening to an unconditional overwrite) if it finds nothing of its own. Plain
  reads and listings publish nothing; a rejected write drops its stale token.
  Both backends. The cljs backend additionally stopped carrying the new ETag
  forward after a successful fenced write: a fenced write always re-reads (konserve
  needs the old metadata for `check-revision!`), so it saved no round trip and was
  the same cross-operation donation.

- **`keys` and `delete-store` listed the whole bucket (JVM) / the bare store-id
  prefix (cljs) instead of the store's own objects.** On the JVM, `-keys` and
  `-delete-store` called `ListObjectsV2` with **no prefix** and filtered by
  store-id client-side, so enumerating one store paged every object of every
  *other* store in the bucket into the client — one request per 1000 bucket
  objects, on every call, growing with each unrelated store added. Measured on a
  bucket of 3.8M objects holding ~1000 stores: a `keys` call on a 3465-object
  store issued ~3833 `ListObjectsV2` requests and pulled ~1 GB to keep 0.09% of
  it, taking ~150s — so `keys` timed out before reading a single value. Every
  object of a store already shares the prefix `<store-id>_` (`storage/->key`,
  and `storage/marker-key`, whose suffix starts with `_`), so S3 can do the
  filtering: `list-objects` takes an optional `prefix`, and both backends pass
  the new `storage/store-prefix`. Cost is now proportional to the store (~4
  requests for that store instead of ~3833). `list-stores` still scans the bucket
  unprefixed — finding every store's marker is genuinely a bucket-wide question.
  No key-layout change, no migration.
- **A store-id that was a prefix of another's saw, read and deleted its data.**
  `data-key?` / `store-file?` matched `(str/starts-with? key store-id)` with no
  separator, so with stores `test` and `test2` in one bucket, `test`'s `keys`
  returned `test2`'s blobs and `delete-store` on `test` **deleted** them. Scoping
  the listing to `<store-id>_` narrows that but does not close it: `test_2`'s
  objects genuinely sit under `test_`. And the leaked store-key is not inert —
  `->key` maps it straight back onto the neighbour's real object, so the outer
  store could **read** its neighbour's values. Both predicates now go through
  `storage/store-key`, which requires the prefix and rejects a remainder
  containing `_` (konserve store-keys are a UUID plus suffix, so they never
  contain one). Reachable only through the backends' own `connect-store` /
  `connect-s3-store`, which take `(str (:id s3-spec))` — `konserve.store`
  enforces a UUID `:id`, and UUID store-ids are structurally immune.

- **`delete-store` deleted nothing on the async path.** `-delete-store :s3` returned
  its inner `delete-store` call *without awaiting it*, so under `{:sync? false}` —
  which is `konserve.store/delete-store`'s **default**, and what Datahike's
  `d/delete-database` uses — the caller got back an un-awaited channel, the objects
  were never removed, `store-exists?` kept returning `true`, and any error was
  swallowed into a channel nobody read. The three sibling methods (`-connect-store`,
  `-create-store`, `-store-exists?`) all await their inner call; this one did not.
  Deleting a store (offboarding a tenant, GDPR erasure) was silently a no-op on S3.
  Every existing `delete-store` test passed `{:sync? true}`, which is why it went
  unnoticed — the regression test added here is deliberately async.
