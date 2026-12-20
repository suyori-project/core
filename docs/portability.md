# Transferring a library

The public [v1 DataPortabilityService](https://github.com/suyori-project/contracts/blob/main/proto/suyori/api/v1/public.proto) accepts the same authenticated session as the other viewer APIs. Both methods are streaming Connect RPCs. Use a client that supports uploads as a stream of messages.

## Export

Call `ExportUserData` with an empty request to download all profiles owned by the caller. Set `profile_id` for one owned profile. Write each `archive_chunk` to the same file in order. Check that the stream ended successfully before keeping the file.

```sh
suyori verify-export library.tar.zst --json
```

The archive contains personal data in clear text after decompression, including any text entered in notes. Protect it like a private document. Checksums detect corruption. Verify the sender separately before trusting an archive.

A single PostgreSQL snapshot covers all profiles in the request. Core writes `manifest.json` and seven regular files under `data/`. Each file contains one JSON object per line. The [manifest](https://github.com/suyori-project/contracts/blob/main/schemas/v1/export-manifest.schema.json) records the SHA-256 of each uncompressed file and the exact number of records. The snapshot timestamp is the latest included profile or history change, or the Unix epoch for an empty account. Identical exports on the same Core version have a stable archive ID and byte order.

| Stream | Contents |
| --- | --- |
| `profiles` | Profile ID, name, default profile and media domain, creation and update times |
| `canonical_media_refs` | Referenced titles, domain-specific external IDs and watched episode coordinates |
| `library_entries` | Status, progress, rewatch and score values, dates, privacy flag and notes |
| `watched_episodes` | Episode completion and watch time |
| `playback_progress` | Position, duration and recording time for an episode or whole title |
| `custom_lists` | Ordered list memberships for each library entry, including empty memberships |
| `playback_preferences` | Language order, auto-skip options and original audio preference |

The transfer excludes account identity, tracker credentials, sessions, sharing consent, operational settings, media files and metadata caches. Existing tracker links and local sharing choices stay in place. A newly restored profile starts with sharing off. For complete instance recovery, use a PostgreSQL backup. Whole-title positions recorded before Core started retaining them cannot be reconstructed from a watch count.

## Import

1. Send exactly one `ImportUserDataRequest.options` first. Include a `merge_policy` and set `dry_run` to preview changes. For a single-profile archive, set `options.profile_id` to direct the data to an existing profile of your own.
2. Send the same file bytes in order in one or more nonempty `archive_chunk` messages. End the upload. Core returns the archive ID and inserted, updated and skipped record counts across the seven streams.
3. Check the projected counts. To apply the changes, repeat the upload with `dry_run` false. Core checks the current data and permissions again. Changes by other clients since the preview can affect the counts.

| Merge policy | Result |
| --- | --- |
| `IMPORT_MERGE_POLICY_KEEP_EXISTING` | Fill gaps and retain existing records. |
| `IMPORT_MERGE_POLICY_PREFER_ARCHIVE` | Insert missing records and replace matching records. Keep records absent from the archive. |
| `IMPORT_MERGE_POLICY_FAIL_ON_CONFLICT` | Abort the transaction if any matching personal record differs. Identical records are skipped. |

Without an explicit destination, Core keeps profile IDs and assigns new profiles to the signed-in account, subject to role limits. An ID belonging to another account is rejected. A profile import preserves the receiving account's existing default. A user import can switch the default under `PREFER_ARCHIVE`. Replaying an unchanged restore performs no further updates.

Core matches catalog references by canonical IDs or external IDs within a single domain. Episode matches require the same title, kind, season and episode number. Ambiguous or contradictory matches abort the import. A new reference supplies enough data to identify the title and its watched episodes on a fresh server. Existing shared catalog records retain their metadata. Importing a library does not dispatch tracker edits or presence updates.

## Limits and errors

Each replica admits two simultaneous transfers. Export chunks are at most 64 KiB. An import accepts up to 4,096 chunks of at most 1 MiB each, with a total compressed limit of 34 MiB. The seven NDJSON files together can contain up to 32 MiB or 150,000 records. Each line can contain up to 256 KiB of JSON. Each list membership or language array is limited to 1,024 values. Send options within 15 seconds and the remaining upload within two minutes.

Core rejects instance archives, missing or repeated members, non-regular files, incorrect checksums, invalid record references and unsupported fields. Each import commits atomically. A failed import leaves the previous library intact. If a user export exceeds the size limit, export individual profiles separately.
