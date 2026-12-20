# Provision accounts with SCIM

By default Core creates an account and one default profile at first sign-in. The inbound SCIM endpoint is disabled. Enable it to manage accounts and role assignments through an identity directory.

## Connect the directory

Mount the same bearer credential in Core and the [OIDC plugin](https://github.com/suyori-project/plugin-identity-oidc#provisioning). Configure the [runner](https://github.com/suyori-project/plugin-runner) with a persistent, private, writable directory for `config.scim_state_file`. All replicas must see the same snapshot and support file locking and atomic rename. Keep the runner on a trusted network. Send all provisioning traffic through Core over HTTPS.

Add the identity provider to Core's existing `plugins` list and configure the group names assigned by your directory.

```yaml
identity:
  default_provider_plugin_id: identity_oidc
  provisioning_mode: scim_only
  scim_bearer_token_file: file:///run/secrets/scim
  rbac:
    roles:
      member: {}
      operator: {ops_read: true}
    group_mappings:
      viewers: [member]
      staff: [operator]
plugins:
  - id: identity_oidc
    categories: [identity]
    endpoint: https://runner.example.org/plugins/identity_oidc
```

Use `scim_only` to require an active directory binding for every session. Existing sessions without a binding lose access in this mode. With `jit`, identities outside the directory can still sign in, and their OIDC group claims determine their roles. In either mode, SCIM takes precedence for an account it manages. Reusing a subject in another provider does not share the account.

## Manage accounts and groups

Set the directory's SCIM base URL to `/scim/v2` on Core's public listener. Use the mounted credential for bearer authentication. Use the OIDC subject as the User's `externalId`. Keep it stable across username or email changes. Add the returned User resource ID to each relevant Group's `members`.

The `viewers` and `staff` groups in this example grant the configured `member` and `operator` roles. Change assignments through Groups. A User's own `roles` or `groups` attributes cannot grant access. Existing sessions pick up new roles without refresh.

Setting `active` to false or deleting the User disables sign-in and revokes browser cookies, native bearer credentials and refresh tokens. Core retains profiles and libraries. Reprovisioning the same subject or reactivating the User preserves those profiles and requires a new login.

## Recover interrupted writes

The first time provisioning is enabled, Core imports existing bindings before accepting sessions for that provider. Core serializes directory changes across replicas using PostgreSQL session advisory locks. Use direct PostgreSQL connections or session pooling. A request that overlaps an update can wait up to five seconds for the lock.

If a directory write succeeds but its database update fails, Core returns HTTP 503. Until reconciliation succeeds, requests using that provider's credentials return `unauthenticated`. Other providers remain independent. Restore connectivity and retry through Core, or send an authenticated `GET /scim/v2/Users`. Core checks the saved directory first and applies the complete set of changes in one transaction. A retry of a previously saved deletion can return HTTP 404. Check the User or Group in the directory before repeating a creation.

Recovery reads pages of up to 200 users and accepts at most 100,000 users and 64 MiB of directory responses. Missing pages, duplicate bindings or inconsistent counts stop recovery. Preserve the directory snapshot during upgrades and restore it alongside its PostgreSQL backup. An empty replacement directory can cause previously managed accounts to be disabled.
