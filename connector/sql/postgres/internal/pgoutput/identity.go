package pgoutput

import (
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"strconv"
)

// SourceIdentity binds a Core reservation to one inspected source. The
// operator must still control slot recreation and publication changes.
type SourceIdentity struct {
	SystemID uint64
	Slot     string
	Digest   [32]byte
}

// Identity uses catalog and replication metadata only. Positions change
// on every read and belong in the checkpoint, outside this identity.
func (r Relation) Identity(p Primary) (SourceIdentity, error) {
	system, err := strconv.ParseUint(p.SystemID, 10, 64)
	if err != nil || system == 0 || strconv.FormatUint(system, 10) != p.SystemID ||
		p.Timeline == 0 || p.DatabaseOID == 0 || p.LoginOID == 0 || !validIdentifier(p.Database) || !validIdentifier(p.Slot) {
		return SourceIdentity{}, errSource
	}
	keyCount := len(r.Layout.Key)
	if !validIdentifier(r.publicationName) || r.Publication.PublicationOID == 0 ||
		r.Layout.TableOID == 0 || r.Layout.TableOID != r.Publication.TableOID ||
		len(r.Message) < 6 || r.Message[0] != 'R' || binary.BigEndian.Uint32(r.Message[1:]) != r.Layout.TableOID ||
		keyCount < 1 || keyCount > 32 || r.Layout.Columns < 1 || r.Layout.Columns > 1600 {
		return SourceIdentity{}, errRelation
	}

	// v2 binds approval to the login OID so recreating a role under the
	// same name cannot inherit the original slot. Use fixed-width integers,
	// zero-terminated PostgreSQL names, counted key offsets and the exact pgoutput relation message.
	data := binary.BigEndian.AppendUint64([]byte("pgoutput/v2\x00"), system)
	data = binary.BigEndian.AppendUint32(data, p.Timeline)
	data = binary.BigEndian.AppendUint32(data, p.DatabaseOID)
	data = binary.BigEndian.AppendUint32(data, p.LoginOID)
	data = binary.BigEndian.AppendUint32(data, r.Publication.PublicationOID)
	for _, name := range []string{p.Database, p.Slot, r.publicationName} {
		data = append(data, name...)
		data = append(data, 0)
	}
	data = append(data, byte(keyCount))
	for i, k := range r.Layout.Key {
		if k < 0 || k >= 1600 || k >= r.Layout.Columns || slices.Contains(r.Layout.Key[:i], k) {
			return SourceIdentity{}, errKey
		}
		data = binary.BigEndian.AppendUint16(data, uint16(k))
	}
	data = append(data, r.Message...)
	return SourceIdentity{SystemID: system, Slot: p.Slot, Digest: sha256.Sum256(data)}, nil
}
