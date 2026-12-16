package pgoutput

import (
	"bytes"
	"encoding/binary"
	"slices"
	"unicode/utf8"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

var (
	errTuple = xerror.New(xerror.KindInvalidInput, "PGOUTPUT_TUPLE", "expected a complete text row with full replica identity")
	errKey   = xerror.New(xerror.KindInvalidInput, "PGOUTPUT_KEY", "expected a stable primary key")
)

// Layout comes from the pinned table schema. Key columns are zero-based
// offsets in the published row. With FULL identity, relation flags alone
// cannot distinguish the primary key from the other columns.
type Layout struct {
	TableOID uint32
	Columns  int
	Key      []int
}

// Change preserves PostgreSQL text values in publication order. A nil
// field means SQL NULL. A nil row means that image does not exist.
type Change struct {
	Before, After []*string
}

// Decode reads one pgoutput v1 row message. The caller must enforce
// aggregate output limits, including reconstructed TOAST values.
func (l Layout) Decode(msg []byte) (Change, error) {
	if l.TableOID == 0 || l.Columns < 1 || l.Columns > 1600 || len(msg) < 6 || len(msg) > 8<<20 || binary.BigEndian.Uint32(msg[1:]) != l.TableOID {
		return Change{}, errTuple
	}
	if len(l.Key) == 0 || len(l.Key) > 32 {
		return Change{}, errKey
	}
	var c Change
	var err error
	rest := msg[5:]
	switch msg[0] {
	case 'U', 'D':
		c.Before, rest, err = l.image(rest, 'O', nil)
		if err != nil {
			return Change{}, err
		}
	case 'I':
	default:
		return Change{}, errTuple
	}
	if msg[0] != 'D' {
		c.After, rest, err = l.image(rest, 'N', c.Before)
		if err != nil {
			return Change{}, err
		}
	}
	if len(rest) != 0 {
		return Change{}, errTuple
	}
	if err := l.checkKey(c); err != nil {
		return Change{}, err
	}
	return c, nil
}

func (l Layout) checkKey(c Change) error {
	for i, k := range l.Key {
		if k < 0 || k >= l.Columns || slices.Contains(l.Key[:i], k) {
			return errKey
		}
		if (c.Before != nil && c.Before[k] == nil) || (c.After != nil && c.After[k] == nil) {
			return errKey
		}
		if c.Before != nil && c.After != nil && *c.Before[k] != *c.After[k] {
			return errKey
		}
	}
	return nil
}

func (l Layout) image(data []byte, tag byte, old []*string) ([]*string, []byte, error) {
	if len(data) < 3+l.Columns || data[0] != tag || int(binary.BigEndian.Uint16(data[1:])) != l.Columns {
		return nil, nil, errTuple
	}
	data = data[3:]
	row := make([]*string, l.Columns)
	for i := range row {
		if len(data) == 0 {
			return nil, nil, errTuple
		}
		kind := data[0]
		data = data[1:]
		switch kind {
		case 'n':
		case 'u':
			if old == nil || old[i] == nil {
				return nil, nil, errTuple
			}
			value := *old[i]
			row[i] = &value
		case 't':
			if len(data) < 4 {
				return nil, nil, errTuple
			}
			n := binary.BigEndian.Uint32(data)
			data = data[4:]
			if uint64(n) > uint64(len(data)) || !utf8.Valid(data[:n]) || bytes.IndexByte(data[:n], 0) >= 0 {
				return nil, nil, errTuple
			}
			value := string(data[:n])
			row[i] = &value
			data = data[n:]
		default:
			return nil, nil, errTuple
		}
	}
	return row, data, nil
}
