package pgoutput

import (
	"context"
	"encoding/binary"
	"io"
)

// ReadStream reads bounded CopyData payloads from one pgoutput v1 stream.
// The caller handles requested feedback using only durable progress, and
// closes the connection after each read, including empty reads.
//
// A keepalive at or beyond Through lets us pause between transactions.
// It does not prove that the window is exhausted. Resume from the last
// durably captured commit, retaining the old position on an empty read.
func (w Window) ReadStream(ctx context.Context, rel Relation, next func(context.Context) ([]byte, error)) ([]Commit, error) {
	open := false
	return w.ReadChanges(ctx, rel, func(ctx context.Context) ([]byte, error) {
		for {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			data, err := next(ctx)
			if err == io.EOF { //nolint:errorlint // Only a bare EOF would be mistaken for a clean boundary.
				return nil, io.ErrUnexpectedEOF
			}
			if err != nil {
				return nil, err
			}
			if len(data) == 0 {
				return nil, ErrProtocol
			}
			switch data[0] {
			case 'k':
				if len(data) != 18 || data[17] > 1 {
					return nil, ErrProtocol
				}
				if !open && binary.BigEndian.Uint64(data[1:]) >= w.Through {
					return nil, io.EOF
				}
			case 'w':
				if len(data) <= 25 {
					return nil, ErrProtocol
				}
				switch data[25] {
				case 'B':
					open = true
				case 'C':
					open = false
				}
				return data[25:], nil
			default:
				return nil, ErrProtocol
			}
		}
	})
}
