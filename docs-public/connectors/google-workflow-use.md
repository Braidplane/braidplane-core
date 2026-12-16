# Approve Google data sharing

Connecting Google lets Braidplane reach the source. Before you run a saved
Google Workspace or BigQuery read, review who can receive the results. A
deployed pipeline needs its own approval, even when it uses an approved query.

## Review a use

Sign in with a browser session. You need permission to update the organization
and execute the query or pipeline. For a deployment, you also need access to
the resolved sources and operations. Confirm that the data owner or shared
drive manager allows you to share these files or tables with the listed recipients.

1. Open the saved query, or open the pipeline and select its deployed environment.
2. Select **Review Google data sharing**. Check the source, outputs, purpose,
   recipients, schedule, destination, operator and retention. For a saved SQL
   destination, inspect the named write operation and confirm who controls that database.
3. Select **Approve for 30 days**. To stop sharing, open the review again
   and select **Withdraw approval**.

A token or machine client cannot approve a use. Once approved, the same rules
apply to requests from the browser, API and CLI. An approval does not grant
Braidplane permissions. Organization administrators manage membership and roles.
New members and machine clients gain access when administrators give them the
required permissions. Remove that access to exclude a recipient.

## What the decision covers

Saved queries share live responses with authorized executors and retained
results with authorized query readers. Clients can export what they receive.
The query review covers on-demand requests, including automation. Only read
operations qualify.

For a pipeline, review the active deployment, its transforms and each saved
SQL destination. Core supports a single Google source with a resolved deployment,
manual or API runs and the listed schedules. Other destinations, unpinned
deployments, artifact transfers, webhook runs and completion triggers do not
qualify for this approval. A run reader can inspect retained run information.
Recovery requires the original decision and retained inputs.

Changes to the reviewed configuration can require another review, including a
new deployment, a changed schedule or a retention change. Check that sharing
is still approved before starting another run. A new approval cannot unlock a
copy made under a previous decision. Older Google results without approval
remain unavailable.

## Stop access and request deletion

Withdrawal and expiry stop further use, including queued work when it reaches
a checked dispatch. A request already delivered to a provider may finish.
Disconnecting or removing a source prevents new reads through that connection.
Reconnecting does not restore deleted copies.

Core keeps saved results, run history and replay checkpoints until their
respective retention jobs remove them. Withdrawal does not erase those records
immediately. Ask the instance operator to handle an erasure request, including
retained backups. Ask each destination operator or export recipient to delete
copies they control. Core cannot recall a delivered file or database write.
