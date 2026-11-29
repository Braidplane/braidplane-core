# Local instance administrator provisioning

The local operator executable is built from `cmd/admin` as `out/braidplane-admin`.
The backend container includes it at `/braidplane-admin`; select that executable
with `--entrypoint` when running an operator command in the image.

`braidplane-admin grant --user <slug>` and `braidplane-admin revoke --user <slug>` are local database-operator commands. They do not use HTTP, signup, passwords, personal access tokens, or email addresses.

The target must already be a verified account. Grant and revoke are idempotent. Revocation refuses to remove the final instance administrator. Every changed role is recorded with the target slug, old and new roles, database operator identity, and timestamp in the same transaction.

The role is global and grants no organization membership. Its audit records have
no tenant foreign key.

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

The first setting is [artifact handoff](../CONFIG.md#ftp-artifact-handoff-activation).
Use `braidplane-admin artifact-handoff --help` for its commands.
