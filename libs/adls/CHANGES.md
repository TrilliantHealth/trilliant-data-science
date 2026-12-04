## 4.7

- `list_fast.direct_children` lists the directories and files directly under a path, with the retries and
  the in-flight limit of the other `list_fast` listings.

### 4.6.20261202

- Downloads that still get a 503 (`ServerBusy`) after the SDK's own retries can start over with backoff.
  This is off by default: set `THDS_ADLS_CONF_SERVER_BUSY_RETRIES` to the number of extra attempts, and
  `THDS_ADLS_CONF_SERVER_BUSY_BACKOFF_SECONDS` to change the waits.

### 4.6.20261201

- `azcopy` reads its concurrency from `AZCOPY_CONCURRENCY_VALUE`, but this library set
  `AZCOPY_CONCURRENCY`, which `azcopy` ignores, so `azcopy` has always used its own default. The library
  no longer sets a concurrency, which keeps that default. An `AZCOPY_CONCURRENCY` in the environment is
  now passed to `azcopy` as `AZCOPY_CONCURRENCY_VALUE`, unless that is already set.

## 4.6

- Require Python 3.11 or newer.

### 4.5.20261111

- `THDS_ADLS_AZCOPY_SYSTEM_RESOURCES_MAX_PROCESSES` limits how many `azcopy` processes run at once in one
  Python process. Transfers over the limit use the Python SDK. By default there is no limit.
- A transfer that fails or is cancelled while `azcopy` runs now stops its `azcopy` process. A cancelled
  async download used to leave it running.

### 4.5.20261016

- Add the `demand-forecast` named root.

### 4.5.20260930

- A blob verified by its etag is served from the local cache even after other blobs with byte-identical
  content were downloaded. The cache held one etag per file content, so many small blobs sharing content
  evicted each other and every read downloaded again. Etags verified before this release are not reused;
  each such file downloads once more.

### 4.5.20260928

- `copy_file` skips an existing destination only when source and destination share at least one hash and
  every hash matches. Two blobs with no comparable hashes (no MD5 and no recorded hash metadata) used to
  count as identical, so the copy was skipped without checking the contents.
- `copy_file` no longer raises when the destination already matches the source and was written by an
  upload rather than a copy. It skipped the copy but still waited on a copy status the blob never had.

### 4.5.20260920

- Retry `ServiceResponseError` (which covers `ServiceResponseTimeoutError`) on sync downloads. A read
  that dies mid-response is the same spurious transport failure as the connection errors already in the
  retry set. It also cannot cross a process boundary: the exception holds a live traceback, so a
  `ProcessPoolExecutor` child that raises it dies in `reduction.dumps` with
  `TypeError: cannot pickle 'traceback' object`, losing both the real error and the worker.

### 4.5.20260722

- `AdlsFqn.parse` accepts a scheme'd container root without a trailing slash: `adls://sa/container` now
  parses to an FQN with an empty path instead of raising `NotAdlsUri`, matching the normalization
  `AdlsRoot.parse` already performed. The scheme-less legacy form is unchanged (a two-word string still
  raises), so parse failure remains a reliable non-ADLS-string detector.

### 4.5.20260623

- Remove a stray `print(remote_hashes, hash_meta)` from the upload-decision path. It only fired when a
  remote blob already existed but its hash did not match (the re-upload-required branch), dumping two
  hash dicts to stdout per such file -- noise that surfaces in volume when overwriting existing output
  with new content (e.g. re-running a pipeline into a dir that holds a prior run's files).

### 4.5.20260602

- Fix `join` (and thus `AdlsRoot / x`, `AdlsFqn(path="") / x`) producing a leading slash when joining
  onto an empty prefix: `join("", "name")` returned `"/name"`, which `to_blob_windows_url` rendered as a
  double slash (`container//name`). Joining a child onto a container root now yields a clean single-slash
  path. Only the empty-prefix case changes; non-empty paths and `adls://` idempotency are unaffected.
- Fix `list_fast` thrashing (and pinning all CPU) when listing a tree with very many files (e.g. the UA
  treatments source, ~160k parquet fragments). The parallel fan-out is nested and recursive and several
  listings share ONE cached connection pool per (account, container) of `default_connection_pool_size`
  (100), so live threads vastly exceeded pool connections; the pool then churned and `urllib3` logged a
  "pool is full" WARNING per discarded connection -- thousands per second, which was itself the CPU spin.
  Capping each executor individually did nothing (unboundedly many executors). Bound total in-flight
  listing _requests_ with a single shared semaphore (`adls_max_inflight_listing_requests`, default 80) so
  concurrency can never oversubscribe the pool regardless of thread/executor count or nesting depth.
- Also stop fetching per-blob properties for subdirectory entries (the recursive listing already
  enumerates their contents) -- a wasted request per subdir, hundreds on a partitioned tree.
- Retry transient connection failures (`ServiceResponseError`/`ServiceRequestError`, wrapping
  `BrokenPipe` and similar drops) on the materializing listing operations -- the same resilience
  downloads already had -- so a single dropped connection no longer reaches `failfast` and aborts the
  whole listing.

### 4.5.20260513

- Add optional `content_disposition` kwarg to `gen_blob_sas_token`. When set, it is baked into the SAS as
  `rscd=...`, so requests using the token receive the given `Content-Disposition` response header. Lets
  callers force a browser download with a custom filename (e.g.
  `attachment; filename="treatments_2024.csv"`) without re-uploading the blob.

### 4.5.20260423

- Drop `InvalidBlobOrBlock` retry and blob-delete logic from `upload()` — suspected cause of silent
  upload failures under fork-based multiprocessing. Restore simple `ResourceModifiedError`-only retries.

### 4.5.20260417

- Delete blob after azcopy failure and before upload retries to prevent InvalidBlobOrBlock errors and
  silent data corruption.
- Re-check upload decision before deleting a blob on InvalidBlobOrBlock to avoid removing a valid
  concurrent upload.
- Capture azcopy JSON error output in CalledProcessError.

### 4.5.20260316

- Add threading lock to Tracker to fix incorrect progress sizes under concurrent downloads

### 4.5.20260225

- Drop Python 3.9 support (`requires-python>=3.10`).

### 4.5.20260219b

- Include ADLS blob path in etag-based fake hash to prevent mops memo key collisions across files that
  share the same Azure ETag.

### 4.5.20260219

- Stop setting hash on existing files in ADLS without a hash by default.

### 4.5.20260211

- Add optional `cache_control` keyword argument to `upload()`, forwarded to Azure `ContentSettings`.

## 4.5

- Support ETag as a 'hash', even though it cannot be computed locally, by _storing_ the etag locally and
  using an actual hash (xxhash) of the file to look up the etag. The theory is that a given xxhash will
  only ever map to one etag in actual practice - and the consequence if it's not the case will be
  additional downloads, so no errors will result.

## 4.4

- Adds `adls.list_fast.multilayer_yield_sources`. Creates `adls.blob_meta` module and moves most of
  `adls.source_tree` to it.

## 4.3

- Updates extension of `core.source`, allowing setting `Source.size` via `source.from_adls` and `Source`s
  returned from `upload`.

### 4.2.20250914

Make `multilayer_yield_blob_meta` match directory path in base case.

### 4.2.20250828

- Add purple lab to `named_roots`

### 4.2.20250825

- `adls.copy.copy_file` checks if all hashes are equal to determine whether to copy src->dest when dest
  already exists (and not just the MD5).

## 4.2

- Add `list_fast` module with `multilayer_yield_blob_meta`, which can support (hopefully) several
  different downstream consumers.

### 4.1.20250718

- The global clients (file and blob container) will now be recreated even in forked processes, because it
  seems like we are observing some issues that might be explained by resources (and potentially locks?)
  getting reused across processes after fork.

### 4.1.20250716

- Retry `ContentLengthMismatch` on synchronous downloads

### 4.1.20250715

- Upload tracker says "uploading ..." instead of "downloading ..."

### 4.1.20250714

- Convert content_settings md5 bytearray to bytes in extract_hashes_from_props

### 4.1.20250709

- Provide sane error message when trying to download a file as a directory.

### 4.1.20250703

- Make common, expected errors when trying to set hash (for downloaded file missing a hash) quieter.

### 4.1.20250702

- Retry `requests.exceptions.ConnectionError` during downloads, since these seem to be a thing now.
- Fix bug where `azcopy` failures were not falling back to SDK downloads.

## 4.1

- Use `azcopy` for uploads over a certain size.

# 4.0

- Switch to `xxh3_128` hash for all new uploads, and prefer it for any download verification where it is
  embedded as the metadata key `hash_xxh3_128_b64`. This is a backward-incompatible change, since we no
  longer compute MD5 automatically for your uploads.
- Completely remove `AdlsHashedResource` - it was mostly obsoleted by `core.Source`, and is now
  completely obsolete since we are preferring a faster hash, `xxh3_128`.
- `adls.upload_through_cache` now returns a `core.Source` object rather than an `AdlsHashedResource`.
- rename `cached_up_down` to `cached`, to encourage namespace import/usage rather than the individual
  functions.

### 3.3.20250604

- Turns off azcopy globally by default

### 3.3.20250603

- Fix various places where we weren't returning connections to the underlying ConnectionPool, which led
  to a lot of verbose logging and potentially some slowdowns?

## 3.3

- `requires-python>=3.9`.

## 3.2

- Adds `adls.source_tree.from_path(<adls_uri_or_fqn>)` so that we can determinstically represent
  directories from ADLS.

## 3.1

- Adds the `copy`, and supporting `sas_tokens`, modules for copying files across ADLS storage locations.

# 3.0

- Remove deprecated `adls.link` alias for `core`.
- Add `named_roots` abstraction that decouples named ADLS storage locations from the `core.env` concept.

### 2.5.20241122

- Fix bug in the way we used a `scope.bound` on a generator that didn't always actually get consumed.

### 2.5.20241015

- Fix for change in how ADLS servers are interpreting length=0 when we didn't know the length of a byte
  stream.

## 2.5

```
- New `FastCachedAzureCliCredential`, which tries to avoid a lot of unnecessary runs of the Azure CLI for token acquisition on developer laptops, saving several seconds of runtime on many common tasks.
```

## 2.4

- Added `metadata` as an optional parameter for upload functions.

## 2.3

- Add global filelock to downloads so that multiple processes on the same machine do not try to download
  the same file in parallel.

## 2.2

- Adding a `UriIsh` union type and a `parse_any` function to the `uri` module.

### 2.1.20240208

- Fix longstanding bug where ResourceModifiedError could result during use of `resource.upload` because
  of a bug in the underlying `thds.core` library having to do with retries.

## 2.1

- Register handlers with `thds.core.source` so that `from_uri` will generate ADLS Source objects without
  hashes.
- Provide `thds.adls.source.from_adls`, which also supports `AdlsHashedResource` conversion into the more
  abstract and optimizable `Source` representation.

# 2.0

- Removing `lazy-object-proxy` from dependencies in favor of native lazy methods.
- `impl.adls_filesystem` is now `impl.make_adls_filesystem_getter` which lazily returns a closure.

## 1.7

- Add an environment variable `THDS_ADLS_UPLOAD_CHUNK_SIZE` (100MB by default) for more configurable
  uploads.

### 1.6.20230810

- Turns out a blob's ETag gets changed when its metadata is changed... which is what we've been doing at
  the end of downloads for files that have no known MD5. This change fixes the explosion that occurs when
  two simultaneous downloads using this same system both try to set the same MD5 on the same blob at the
  same time, and only one of them succeeds because the etag changes (and we conservatively don't change
  things if they've changed since we downloaded them).

## 1.6

- Set (missing) MD5s on all files downloaded via this library.
- All downloads will go into the cache now if one is provided. Previously, files with no known md5 would
  not have been downloaded there at all, but this was unnecessarily cautious, since files in the cache
  are not 'trusted' in any way.
- Disable symlinks to/from caches by default. They cause too many problems.
- Additionally, start putting the cache on the same volume as the repo checkout in GitHub runners. This
  will avoid the need for symlinks or copies, and won't require any more space, since hardlinks will be
  an option.

## 1.5

- Add `defaults` module that contains some simple env-based defaults for DS.

## 1.4

- Add write-through caching to `thds.adls.resource`.
- Provide `download_to_cache` and `upload_through_cache` shortcuts that are the simplest possible call
  when all you want is to upload or download some read-only bytes and you're sure you want to use the
  machine-global cache.
- Provide `resource.verify_or_create`, which checks a serialized resource pointer (a JSON file committed
  to the repository) and (re)creates the resource if that pointer cannot be found or the URI/FQN does not
  match what is expected. This is very handy for caching large test resources on ADLS and enabling them
  to be created transparently and non-imperatively, including in CI.

## 1.3

- Add a machine-global optimizing downloader that skips downloads based on local presence of the file and
  matching MD5. Additionally, add a linking cache implementation that can be inserted to optionally check
  a shared location for previous downloads. See `thds.adls.download` and `thds.adls.ro_cache`.

- `AdlsFqn` now supports the `.parent` property, which is the inverse of `join`, and behaves much like
  `pathlib.Path.parent`.

- New `abfss://` URI formatter for `AdlsFqn`.

## 1.2

- Automatically embed `MD5` sum in all files uploaded using the ADLSFileSystem utility. This also allows
  us to skip uploading a file if we detect that it's already been uploaded and has a matching checksum.
