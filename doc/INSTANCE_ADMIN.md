# Instance administration

The local operator executable is built from `cmd/admin` as `out/braidplane-admin`.
The backend container includes it at `/braidplane-admin`; select that executable
with `--entrypoint` when running an operator command in the image.

`braidplane-admin grant --user <slug>` and `braidplane-admin revoke --user <slug>` are local database-operator commands. They do not use HTTP, signup, passwords, personal access tokens, or email addresses.

The target must already be a verified account. Grant and revoke are idempotent. Revocation refuses to remove the final instance administrator. Every changed role is recorded with the target slug, old and new roles, database operator identity, and timestamp in the same transaction.

The role is global and grants no organization membership. Its audit records have
no tenant foreign key.

## Account and organization removal

Core migration 84 reserves [resource slugs](../docs-public/api/resource-slugs.md)
after permanent deletion. An account and an organization each have an
installation-wide slug. Removing an organization leaves its members' accounts
intact. An administrator cannot bootstrap a new account with a retired slug.

Use the account and organization deletion workflows for removal. Keep the
ownership, last-administrator, pending work and provider cleanup checks in
those workflows. Preserve the `braidplane_admin.resource_slug_reservations`
table when removing data or restoring from backup. Clearing it could make
an old audit entry or queued job point to a different resource.

Each reservation contains a digest of the resource type, scope and slug.
It persists after account deletion. An operator who knows a slug and has
access to this table can check whether it was used. Restrict access to the
table and its backups accordingly. Core generates random slugs for new
accounts. Earlier installations may have human-readable account slugs.

## Read instance inventory

On the instance, sign in as a verified global `super_admin`. Create a personal
access token under **Account → Security → Personal access tokens**. Leave token
management off and set an expiry. Load the token into `BRAIDPLANE_PAT` from
your secret manager and set the API URL on your workstation.

```sh
export BRAIDPLANE_SERVER_URL='https://braidplane.example/api'
braidplane-admin inventory organizations --limit 1
braidplane-admin inventory users
braidplane-admin inventory users --slug operator
braidplane-admin inventory users --email operator@example.test
```

The server checks the user's current global role on every request. Use the
exact stored email address for email lookup. The response identifies accounts
by slug and includes their name, global role, verification status, and
creation time.

```json
{
  "items": [{"slug": "acme", "name": "Acme", "created_at": "2026-01-01T12:00:00Z"}],
  "next_cursor": "acme"
}
```

Pass `--cursor acme` with the same command and filters to fetch the next page.
The final page omits `next_cursor`. The default page size is 20 and the maximum
is 100. The regular `braidplane organization list` follows your memberships.

### Inspect one organization

```sh
braidplane-admin inventory projects --organization acme
braidplane-admin inventory data-sources --organization acme
braidplane-admin inventory pipelines --organization acme
braidplane-admin inventory deployments --organization acme --limit 20
```

Each command requires the organization slug. Use the same organization and
command when passing a cursor. An empty page has `"items":[]`, including when
the organization slug does not exist. Data sources show their type, active
flag, and schema import status. Pipelines show their project and sync status.
Deployments show the project, environment, pipeline, version spec hash,
revision, deployment time, and whether execution is paused.

Retain backend logs at info level for `instance.inventory.read` audit events.
These events record the actor, action, scope, outcome, and selected organization
for resource reads. Omit query strings
from reverse-proxy access logs because email lookup sends the filter as a
query parameter.

## First administrator with closed registration

On a new installation, a trusted database operator can create the first local
administrator without opening HTTP signup or configuring Google:

```sh
braidplane-admin bootstrap --user owner --name 'Instance Owner' \
  --email owner@example.test --email-ownership-verified < /protected/bootstrap-password
```

Supply one password (8–1024 bytes) on stdin, optionally followed by a newline.
Use `--password-stdin-raw` to read 8–1024 UTF-8 characters exactly as supplied.
In this mode, a final newline is part of the password. Use the JSON login API for
passwords with line breaks, which browser password fields strip.
Use a protected temporary file or secret-manager pipe; do not place the password
in command arguments, shell history or logs. Remove the temporary file after use.
The operator must independently verify ownership of the supplied email address;
the explicit flag records that responsibility but does not perform SMTP
verification. The account can then use normal local login and SMTP
password recovery. No OAuth credentials, vendor service, or public signup are
needed for this command.

Bootstrap creates a new account and grants its role in one transaction, sharing
the lock used by grant/revoke. It refuses to run if any instance administrator
exists and never overwrites an existing account or password. Conflicting emails
or slugs cause the command to fail; it never adopts an existing account.
The role audit records the database operator. The new administrator has no
organization membership. Use the normal verified-account grant/revoke commands
for subsequent role management.

Run with the installation's intended configuration and a protected operator DB
identity. The command is unavailable over HTTP. The operator remains responsible
for database recovery and key custody. Bootstrap cannot restore the original
encryption keys or recover existing users' passwords.

## Invite users with closed registration

Keep `SELF_SERVICE_REGISTRATION_ENABLED=false` in both the backend and
frontend. Configure SMTP and the frontend URL so the worker can deliver
invitation and verification emails with links to this instance.

1. A member with permission to invite users opens **Members** in the
   organization, enters the recipient's email address, and selects a role.
2. The recipient opens the invitation email. If they already have an account,
   they sign in. Otherwise, they select **Create one** and enter the invited
   email address, a name, and a password.
3. A new user opens the verification email and submits its code. They sign in
   with the verified email address, then open **Account → Invitations** and
   accept the invitation to join the organization.

If the invitation expires or is revoked before verification, ask the
organization for a fresh invitation to the same address. If the role was
archived, the organization first revokes the old invitation, then sends a
new one with an active role. Use **Resend verification code** if the code also
expired. If you already created an account and lost its password, use password
recovery. First-time Google account creation requires open public registration.

Keep invitation links private. If a reverse proxy logs requests, omit query
strings from its access logs so it does not record emailed invitation tokens.

## Deployment settings

The migration owner owns `braidplane_admin`, which holds database settings for
the deployment operator. The API, worker, and executor roles have no direct
access to that schema. A feature that needs to read a setting grants the
specific runtime capability it uses.

Expose setting changes through explicit `braidplane-admin` commands using
protected operator database credentials. Each command defines its own
validation and operational requirements.

The first setting is [artifact handoff](../CONFIG.md#artifact-handoff-activation).
Use `braidplane-admin artifact-handoff --help` for its commands.
