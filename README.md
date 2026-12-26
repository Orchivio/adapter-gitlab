# Orchivio GitLab adapter

A standalone `plugin.v1` code host adapter for GitLab Self-Managed and GitLab.com. Run one process per GitLab instance. Tenants connect their own groups or projects through a form, or a user through OAuth. The adapter opens merge requests, polls merge request comments, and issues short-lived project access tokens for clone and push.

## Configuration

| Variable | Value |
| --- | --- |
| `GITLAB_URL` | Required. The GitLab base URL, including any context path, e.g. `https://gitlab.com` |
| `GITLAB_POLL_INTERVAL` | How often merge request notes are polled, default `30s` |
| `ORCHIVIO_GRPC_ADDR` | The gRPC listen address, default `127.0.0.1:7401` |
| `GITLAB_CLIENT_ID` | Optional. Application ID of an OAuth application on this instance (scope `api`, redirect URI `<orchestrator>/oauth/callback/gitlab`). Enables OAuth connect |
| `GITLAB_CLIENT_SECRET_REF` | The application secret as a secret reference (`env://NAME` or `file:///path`); required when `GITLAB_CLIENT_ID` is set |

The process holds no tenant secrets. Each call brings the tenant's connections from the orchestrator.

## Connecting a tenant

Tenants connect by form or, when the OAuth application is configured, by OAuth. `GetCapabilities` lists the form fields:

- `path` (required): a group or project path, e.g. `acme` or `acme/backend/api`
- `token` (required, secret): a group, project or personal access token with scope `api` and the Maintainer role on that path

`CompleteConnect` checks the token with `GET /user`. It then looks up the path as a group, or else as a project, and requires the token's user to have at least Maintainer access (level 40). The result has `external_id` `group:<id>` or `project:<id>`, and the label is the full path. That user is the bot: `@<username>` in a comment sets `mentions_bot`, and the poller drops the bot's own notes.

### OAuth

With `GITLAB_CLIENT_ID` and a resolvable `GITLAB_CLIENT_SECRET_REF`, `GetCapabilities` reports `supports_oauth_connect`; otherwise `BeginConnect` is `FAILED_PRECONDITION`. `BeginConnect` returns `/oauth/authorize` with scope `api`. `CompleteConnect` with the callback query trades the code at `/oauth/token`, reads `GET /user` with the Bearer token and returns `external_id` `user:<id>`, label `@<username>`, and a credential `{"auth":"oauth","access","refresh","expiry",...}` with `refresh_after` ten minutes before the 2 h expiry. `RefreshCredential` renews it; `invalid_grant` (or a credential without refresh token) is `UNAUTHENTICATED`, so the orchestrator marks the connection `needs_reauth`; a refresh while OAuth is not configured (lost client id or secret) is `UNAVAILABLE` and retried. Without `expires_in` the token is assumed to live 2 h. The callback must carry `state`. `Disconnect` revokes the token at `/oauth/revoke` (best effort). Form credentials have no `auth` field and keep `PRIVATE-TOKEN`.

Changing the orchestrator's public URL changes the redirect URI: register the new one in the GitLab application and re-consent.

With OAuth Orchivio acts as the consenting user: that user is the bot, and its own notes are ignored. Consent with a technical user, not a person.

A user connection covers every project on which the user has at least Maintainer access; `CheckAccess` checks that per project with the same member lookup as the form connect.

A tenant can have any number of connections. For each repo the adapter uses the connection with the longest matching path prefix; only when no group or project connection matches does it use the (first) OAuth user connection. An explicit path is the narrower, deliberate choice.

## Clone and push tokens

`IssueRepoCredentials` creates one project access token per repo through `POST /projects/:id/access_tokens`. Each token gets the Developer role, scope `read_repository` (plus `write_repository` for push), and expires at midnight UTC tomorrow. `credential_id` encodes only project and token ids. `RevokeRepoCredentials` uses it to delete the tokens, even after an adapter restart. Project access tokens need a paid tier on GitLab.com. If an instance cannot create them, the call fails with `FAILED_PRECONDITION` and names the repo. [Project access token API](https://docs.gitlab.com/api/project_access_tokens/)

## Review comments

`StreamEvents` polls each requested repo for open merge requests whose source branch starts with `orchivio/` and whose source project is the repo itself, so forks are skipped. It then reads their notes since the cursor, with a two-minute overlap, and dedups by `note:<id>`. System notes and the bot's own notes are dropped. If one repo fails, the error is logged and the other repos keep streaming.
The orchestrator may pass `poll_interval_seconds` (slower polling while webhooks arrive); 0 keeps `GITLAB_POLL_INTERVAL`.

### Webhooks (optional)

Create a webhook secret for the connection in the orchestrator (`POST …/connections/{id}/webhook` returns URL and secret). In GitLab, add a project or group webhook with that URL, the secret as *Secret token* and the trigger *Comments*. `HandleWebhook` compares `X-Gitlab-Token` with the secret in constant time; a mismatch, a missing header or an empty secret is `UNAUTHENTICATED`. A note becomes the same event polling would emit (`note:<id>`, same filters: open MR on an `orchivio/` branch of the same project, no system notes and no notes by the bot of any of the tenant's connections (`credentials`), project inside the connection's path), so the orchestrator dedups. Everything else is acknowledged without events. Polling continues as the fallback.

## Network

Outbound HTTP honours `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY`. `SSL_CERT_FILE` adds a custom CA (for example a self-signed GitLab) to the system roots on every platform. `SSL_CERT_DIR` works on Linux.

## Build and test

Until the contract `v0.4.0` tag is published, `go.mod` still names `v0.3.0`, and the build uses the parent directory's `go.work`, which includes `../orchestrator/contract`.

```sh
go vet ./... && go test -race ./...
go build -o /tmp/orchivio-gitlab-adapter ./cmd/orchivio-gitlab-adapter
```
