package authorization

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

type PublicationScope struct {
	ReportingScope
	Target int64
	Name   slug.Slug
}
type (
	PublicationTarget = dbgen.ApplicationFamilyRow
	PublicationEvent  = dbgen.ApplicationJournalRow
)

func (s PublicationScope) Lock(ctx context.Context, tx postgres.DBTX) error {
	_, err := dbgen.New(tx).LockApplicationProject(ctx, dbgen.LockApplicationProjectParams{OrganizationID: s.Organization, ProjectID: int(s.Project)})
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	return nil
}

func (s PublicationScope) Family(ctx context.Context, tx postgres.DBTX) ([]PublicationTarget, error) {
	rows, err := dbgen.New(tx).ApplicationFamily(ctx, dbgen.ApplicationFamilyParams{OrganizationID: s.Organization, ProjectID: s.Project, Slug: s.Name})
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	return rows, nil
}

func (s PublicationScope) Journal(ctx context.Context, tx postgres.DBTX) ([]PublicationEvent, error) {
	rows, err := dbgen.New(tx).ApplicationJournal(ctx, dbgen.ApplicationJournalParams{OrganizationID: s.Organization, ProjectID: s.Project, Attachment: s.Attachment, TargetID: s.Target})
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	return rows, nil
}

func (s PublicationScope) Snapshot(ctx context.Context, tx postgres.DBTX, generation int64) ([]byte, error) {
	b, err := dbgen.New(tx).ApplicationSnapshot(ctx, dbgen.ApplicationSnapshotParams{OrganizationID: s.Organization, ProjectID: s.Project, Attachment: s.Attachment, TargetID: s.Target, Generation: generation})
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	return b, nil
}

func (s PublicationScope) Record(ctx context.Context, tx postgres.DBTX, e *PublicationEvent, b []byte) error {
	t, err := dbgen.New(tx).RecordApplicationPublication(ctx, dbgen.RecordApplicationPublicationParams{
		OrganizationID: s.Organization, ProjectID: s.Project, Attachment: s.Attachment, TargetID: s.Target,
		RequestKey: e.RequestKey, RequestDigest: e.RequestDigest, Actor: e.Actor, Operation: e.Operation, Generation: e.Generation, PreviousDigest: e.PreviousDigest, RevisionDigest: e.RevisionDigest, Outcome: e.Outcome, Snapshot: b,
	})
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	e.RecordedAt = t
	return nil
}

func (s PublicationScope) Retire(ctx context.Context, tx postgres.DBTX, count int) error {
	n, err := dbgen.New(tx).RetireApplicationTargets(ctx, dbgen.RetireApplicationTargetsParams{OrganizationID: s.Organization, ProjectID: s.Project, Slug: s.Name})
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if n != int64(count) {
		return xerror.Unexpected()
	}
	return nil
}

func (s PublicationScope) ActiveRevision(ctx context.Context, tx postgres.DBTX) (int64, string, []byte, error) {
	row, err := dbgen.New(tx).ActiveApplicationRevision(ctx, dbgen.ActiveApplicationRevisionParams{OrganizationID: s.Organization, ProjectID: s.Project, Attachment: s.Attachment, TargetID: s.Target, Slug: s.Name})
	if err != nil {
		return 0, "", nil, xerror.Unexpected().With(err)
	}
	return row.Generation, row.RevisionDigest, row.Snapshot, nil
}
