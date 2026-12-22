# Resource slugs

Choose a slug you can keep. URLs, automation and Git definitions use it to
identify a resource within its scope. To change the label people see, edit
the name. Keep the slug in the URL and omit it from the update body.
For example, the API returns HTTP 400 if you send `metadata.slug` when
updating a pipeline or saving a draft, even if it matches the URL. Keep
`metadata.slug` in the full pipeline file you use with Git or the CLI.

Archiving a resource keeps its slug. Restoring it brings back the same
resource. Permanent deletion removes the resource and reserves its slug
in that scope. A link to a deleted resource cannot open a new one.

If a schedule, webhook or completion trigger needs a run slug that is already
reserved, Core records the failure or skips the retry. Check the original
outcome before starting a new run. Grant access to any replacement resource
separately. A grant scoped to the old resource does not transfer.

If creation returns HTTP 409 for a slug, restore the original resource where
possible or choose a different slug. When you let Core generate a slug, use
the value in the response. It may include a suffix.

## Where a slug must be unique

Each resource type has its own set of slugs. For example, two organizations
can each have a project called `billing`. Two data sources can each have a
query called `orders`.

| Scope | Resources | What happens on removal |
|---|---|---|
| Installation | Accounts and organizations | Closing an account or deleting an organization retires its slug. Existing checks for ownership, outstanding work and cleanup still apply. |
| Account | Personal access tokens | Revoking a token keeps its record. Removing that record retires its slug. |
| Organization | Projects, environments, data sources and roles | Project deletion is permanent. A deleted environment stays in the catalog. Restore an archived source or custom role to use it again. |
| Organization | API keys, alert destinations and alert policies | Removing a revoked key or deleting a destination or policy retires its slug. |
| Organization | Invitations, credentials, OAuth installs, notification connections and records, events, retention runs, repository setups, pipeline proposals, Proof candidates, observations, reviews and receipts | The slug stays reserved when Core removes the record, including during retention cleanup. |
| Project | Pipelines and ODCS contracts | Git can restore a removed pipeline. Archiving a contract keeps its identity and revisions. |
| Contract | ODCS revisions | Each revision has its own permanent slug. |
| Pipeline | Logical data source references | Deleting a reference retires its slug. Change the binding to switch connections. |
| Data source | Saved queries | Restore an archived query to use it again. Purging removes its history and retires its slug. |
| Project and environment | Application targets | A retired target keeps its slug. A replacement needs a fresh slug and its own resource grants. |
| Project and environment | Reporting outputs | Withdrawal or removal of the producer keeps the output slug reserved. Use a fresh slug and separate resource grants for a new approval. |
| Project and environment | Triggers, runs, schedule fires, retry attempts and validation results | Disabling an environment keeps the association. Removing a trigger or expiring a run leaves its slug reserved. |

Core also generates installation-wide identifiers for account deletion
requests, scoped grants, alert delivery attempts, query executions, drift
reports and run recency episodes. They stay reserved after removal. Knowing
a slug never grants access to the resource.

Step slugs belong to a pipeline version. Changing a step slug removes one
step and adds another. Update references to that step in the same change.
Query parameters belong to the saved definition. Updating a query can replace
its parameters. Core can rebuild the pipeline list and schema cache without
changing the identity of the pipeline or data source.

## Change a connection

Keep the authored `data_source_ref` in Git. For example, bind `pricing` to
`supplier-test` in development and `supplier-db` in production. To switch
production to `supplier-next`, update the production binding for `pricing`.

```sh
braidplane data-source-binding upsert pricing --project ops \
  --pipeline customer-export --environment prod --data-source supplier-next \
  --confirm-environment prod
```

The last flag confirms the exact slug of a protected environment. Review the
[deployment targets](../getting-started/pipeline-specifications.md#review-deployment-targets)
and confirm the new deployment. Check any saved operations on the new source.
Proof checks the selected environment and binding. A receipt for the old
target cannot approve the new target.

Git reconciliation identifies a pipeline by `metadata.slug`. Moving the
file or editing `metadata.name` keeps that identity. A different slug
identifies another pipeline. A full, successful reconciliation archives
pipelines missing from Git. Reintroducing the original slug restores that
pipeline, including its history. Choose a fresh slug for an unrelated pipeline.
If a query or sink names a deleted logical reference, reconciliation and
repository replacement leave the current version in place. Use a fresh
reference in Git and configure its bindings.

## Upgrading an existing installation

Core migration 84 changes workflows that previously deleted and recreated a
resource under the same slug. Check provisioning scripts, Git imports and
cleanup jobs before upgrading. Stop reusing purged query slugs and archived
role slugs. If you supply a slug when creating an organization, role or query,
a conflict now fails the request. Earlier versions could add a suffix to a
slug you supplied.

Read schedule fire and retry slugs from Core. New fires for trigger slugs
longer than 69 characters use a digest of the full slug so two long names
with the same prefix stay distinct. Existing fires and queued jobs keep their
identifiers. New retries of long existing run slugs also leave room for the
attempt number.

The migration preserves existing slugs, names, grants and Proof fingerprints.
It reserves current and archived slugs. It also recovers some deleted slugs
from recorded and queued audit events, pending project cleanup jobs, completion
trigger revisions and run history, including intermediate attempts.
The database keeps one digest per resource type, scope and
slug, even after permanent deletion. This includes accounts, events and runs.
An operator with database access can check whether a known slug was used.
Allow space for these records to grow and time for the migration to scan existing
rows while writes are paused. Include the reservations in database backups
and preserve them when removing accounts and organizations.

The migration cannot reconstruct every slug removed before the upgrade or
separate histories that already shared a slug. Review old links and queued
work before reusing an installation with that history. If several application
targets already share a slug, the migration preserves each target and keeps
its grants separate. It also preserves roles that already share a slug.
The permissions list shows only the active role. If several archived roles
share a slug and none is active, the list is empty and a restore fails.
Use a fresh role slug for new permissions.
