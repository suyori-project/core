# Metadata test inputs

The container suite starts the production adapters in the plugin runner. Local HTTP handlers serve the provider protocols. They reject requests with missing fixture credentials and keep request URLs out of the logs.

`vectors.json` uses the shapes documented in the [TMDB v3 examples](https://github.com/suyori-project/plugin-metadata-tmdb/tree/c982be9f899f20094ff28dc166c7cba3a8fc7384/tests/fixtures) and [TVDB v4 samples](https://github.com/suyori-project/plugin-metadata-tvdb/tree/5734c66458c38a9606247fe2143e4d6b976bd357/tests/fixtures). The titles, localized descriptions, art, episode data, provider failures and mappings are synthetic. The differing values let the tests identify the source of each field. The sparse records exercise nullable collections and missing translations.

`anime-records.json` supplies original test titles for the AniList GraphQL and AniDB XML handlers. The entries have different episode numbering and matching air dates. The numbered special shares a number with a regular episode.

`mappings.json` is a test-only dataset for the mapping adapter. Repeated provider values across different domains are deliberate. Episodes 1–12 of the Anime entry correspond to AniDB episodes 3–14. The Show's two trackers use different offsets to test both import and delivery.

Run `python3 tests/container/metadata.py` from the repository root with the Core image built as `suyori-core:test`. The suite creates and removes its own PostgreSQL database, mounted files, runner, worker and two Core containers. It requires a Linux container runtime with host networking.
