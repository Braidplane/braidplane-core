# Stripe data source

The [Stripe connector guide](../../docs-public/connectors/stripe.md) defines the account and mode boundaries, connection probe, list statement, row schema, pagination and reconciliation limits. Stripe has a source role because revenue joins require only reads. The connector exposes no sink, provider mutations or event triggers.

Create and test requests use `type: stripe`, `config.mode` and write-only `credentials.api_key`. The shared credential service resolves the saved organization's key at execution. The adapter uses the official Stripe Go SDK with a fixed HTTPS endpoint. Schema refresh imports the supported projection into the shared object API schema cache. A refreshed schema does not establish resource permissions.

## Stripe Apps OAuth

Register a [Stripe App with OAuth](https://docs.stripe.com/stripe-apps/api-authentication/oauth)
and public distribution. Set the exact callback URI for each enabled mode.
Use the external test links for approved testers. Public installation links work
after Stripe approves and publishes the app.

The connection test lists one customer, so the app needs `customer_read`.
Add `subscription_read`, `invoice_read` or `payment_intent_read` for the
resources your pipelines read.

[Invoice changes](../../docs-public/connectors/stripe.md#read-invoice-changes)
need both `event_read` and `invoice_read`. Stripe's [app permissions](https://docs.stripe.com/stripe-apps/reference/permissions)
give `event_read` access to all event types. Leave it out if you only list
invoices. If the connection test passes but the event request returns 403,
check the installed app's permissions for that account and mode before retrying.

The app developer's API key is a deployment secret for the token exchange. The data source reads with the installing account's access token. The shared credential service stores the grant and rotates refresh tokens. Deployments can run the restricted-key connector without registering a Stripe App.

## Resume invoice changes

Record the UTC time in whole seconds before the invoice backfill starts.
After the backfill succeeds, [seed the event watermark](../../docs-public/connectors/stripe.md#resume-invoice-changes)
with that earlier time. For example, if the backfill ran from 09:00 to
10:00 UTC, seed at 09:00 so a payment at 09:15 is in scope. Use the same
account and mode for both reads. The watermark tracks event time, so it can pick up a payment on
an older invoice. After a successful read and any dependent writes, Core
saves the window cutoff even when the window was empty. A failed read or
write leaves the previous checkpoint in place.
