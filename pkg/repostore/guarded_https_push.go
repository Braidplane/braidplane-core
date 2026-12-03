package repostore

import (
	"bufio"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
)

type gitPushBinding struct {
	ref, base, commit string
	dispatched        atomic.Bool
}

func (relay *gitReadRelay) forwardPush(w http.ResponseWriter, r *http.Request, transport http.RoundTripper,
	push *gitPushBinding, destination, responseType, username, password string,
) {
	const limit = gitReadFetchMaxBytes
	if r.ContentLength > limit {
		relay.fail(w, ErrRepositorySetup.Detail("Git push exceeded the byte limit"))
		return
	}
	body := bufio.NewReader(http.MaxBytesReader(w, r.Body, limit))
	prefix, probe, err := push.readCommand(body)
	if err != nil {
		relay.fail(w, err)
		return
	}
	if probe {
		// Git probes the relay before a chunked push. Discovery already checked the provider.
		w.Header().Set("Content-Type", responseType)
		w.WriteHeader(http.StatusOK)
		return
	}
	pack, err := os.CreateTemp("", "braidplane-git-push-*")
	if err != nil {
		relay.fail(w, ErrRepositorySetup.With(err))
		return
	}
	defer func() {
		_ = pack.Close()
		_ = os.Remove(pack.Name())
	}()
	length, err := io.Copy(pack, io.MultiReader(strings.NewReader(prefix), body))
	if err != nil {
		relay.fail(w, ErrRepositorySetup.Detail("Git push request was incomplete or exceeded the byte limit"))
		return
	}
	if _, err := pack.Seek(0, io.SeekStart); err != nil {
		relay.fail(w, ErrRepositorySetup.With(err))
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, destination, io.NopCloser(pack))
	if err != nil {
		relay.fail(w, ErrRepositorySetup.With(err))
		return
	}
	req.ContentLength = length
	req.Header.Set("Content-Type", "application/x-git-receive-pack-request")
	if username != "" || password != "" {
		req.SetBasicAuth(username, password)
	}
	if err := providercall.CheckDispatch(r.Context()); err != nil {
		relay.fail(w, err)
		return
	}
	if !push.dispatched.CompareAndSwap(false, true) {
		relay.fail(w, ErrRepositorySetup.Detail("Git push already dispatched"))
		return
	}
	relay.send(w, req, transport, responseType)
}

func (push *gitPushBinding) readCommand(body *bufio.Reader) (prefix string, probe bool, err error) {
	invalid := ErrRepositorySetup.Detail("Git push did not match the saved branch and commit")
	packet, err := readGitPushPacket(body)
	if err != nil {
		return "", false, invalid
	}
	if packet == "0000" {
		if _, err := body.Peek(1); err != io.EOF {
			return "", false, invalid
		}
		return "", true, nil
	}
	if strings.TrimSuffix(packet[4:], "\n") == "shallow "+push.base {
		prefix = packet
		packet, err = readGitPushPacket(body)
		if err != nil {
			return "", false, invalid
		}
	}
	// Exactly one update command followed by a flush packet and an object pack.
	var flush [4]byte
	if _, err := io.ReadFull(body, flush[:]); err != nil || string(flush[:]) != "0000" {
		return "", false, invalid
	}
	update, rawCapabilities, _ := strings.Cut(packet[4:], "\x00")
	capabilities := strings.Fields(rawCapabilities)
	pack, err := body.Peek(4)
	if update != push.base+" "+push.commit+" "+push.ref || slices.Contains(capabilities, "push-options") ||
		!slices.Contains(capabilities, "report-status") && !slices.Contains(capabilities, "report-status-v2") ||
		err != nil || string(pack) != "PACK" {
		return "", false, invalid
	}
	return prefix + packet + string(flush[:]), false, nil
}

func readGitPushPacket(body io.Reader) (string, error) {
	var header [4]byte
	if _, err := io.ReadFull(body, header[:]); err != nil {
		return "", ErrRepositorySetup.With(err)
	}
	if string(header[:]) == "0000" {
		return "0000", nil
	}
	size, err := strconv.ParseUint(string(header[:]), 16, 16)
	if err != nil || size <= 4 || size > 65520 {
		return "", ErrRepositorySetup.Detail("invalid Git push packet size")
	}
	payload := make([]byte, size-4)
	if _, err := io.ReadFull(body, payload); err != nil {
		return "", ErrRepositorySetup.With(err)
	}
	return string(header[:]) + string(payload), nil
}
