package pgoutput

import (
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSourceIdentity(t *testing.T) {
	t.Parallel()
	w, _ := fixture(t)
	r := Relation{
		publicationName: "feed",
		Publication:     Publication{PublicationOID: 3, TableOID: 16385},
		Layout:          Layout{TableOID: 16385, Columns: 2, Key: []int{0}},
		Message:         w.Relation,
	}
	p := Primary{SystemID: "123", Timeline: 1, Database: "sales", DatabaseOID: 2, LoginOID: 4, Slot: "orders"}
	id, err := r.Identity(p)
	require.NoError(t, err)
	require.Equal(t, uint64(123), id.SystemID)
	require.Equal(t, p.Slot, id.Slot)
	require.Equal(t, "b889e542f64b41882c4c92edbd121d5b0e6294ff52e1e06404c6c9669515b651", hex.EncodeToString(id.Digest[:]))

	for _, change := range []func(*Primary, *Relation){
		func(p *Primary, _ *Relation) { p.SystemID = "124" },
		func(p *Primary, _ *Relation) { p.DatabaseOID++ },
		func(p *Primary, _ *Relation) { p.LoginOID++ },
		func(p *Primary, _ *Relation) { p.Timeline++ },
		func(p *Primary, _ *Relation) { p.Database = "sale" },
		func(p *Primary, _ *Relation) { p.Slot = "archive" },
		func(_ *Primary, r *Relation) { r.publicationName = "other" },
		func(_ *Primary, r *Relation) { r.Publication.PublicationOID++ },
		func(_ *Primary, r *Relation) { r.Layout.Key = []int{1} },
	} {
		source, table := p, r
		change(&source, &table)
		changed, err := table.Identity(source)
		require.NoError(t, err)
		require.NotEqual(t, id.Digest, changed.Digest)
	}
	for _, system := range []string{"", "0", "0123", "18446744073709551616"} {
		bad := p
		bad.SystemID = system
		_, err := r.Identity(bad)
		require.Error(t, err)
	}
	missing := p
	missing.LoginOID = 0
	_, err = r.Identity(missing)
	require.ErrorIs(t, err, errSource)
	r.Layout.Key = []int{0, 0}
	_, err = r.Identity(p)
	require.Error(t, err)
}
