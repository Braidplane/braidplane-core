package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/asn1"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"slices"
	"time"

	"golang.org/x/crypto/ocsp"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const (
	statusCacheHost = "ocsp.snowflakecomputing.com"
	statusCachePath = "/ocsp_response_cache.json"
)

var errSnowflakeCertificateStatus = xerror.Unavailable(xerror.DataSource).
	Detail("Snowflake certificate revocation status could not be verified")

func (s *delegatedTransport) verifyCertificate(state tls.ConnectionState) (err error) {
	defer func() {
		if err != nil {
			s.stop(err)
		}
	}()
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	ctx = providercall.WithCheck(ctx, func(context.Context) error { return s.check() })
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+statusCacheHost+statusCachePath, http.NoBody)
	if err != nil {
		return errSnowflakeCertificateStatus
	}
	transport := providercall.HTTPTransport{Base: s.status, MaxResponseBytes: 16 << 20}
	response, err := transport.RoundTrip(request)
	if err != nil {
		return errSnowflakeCertificateStatus
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return errSnowflakeCertificateStatus
	}
	var entries map[string][]json.RawMessage
	if err := json.NewDecoder(response.Body).Decode(&entries); err != nil || len(state.VerifiedChains) == 0 {
		return errSnowflakeCertificateStatus
	}
	now := time.Now()
	for _, chain := range state.VerifiedChains {
		if len(chain) < 2 {
			return errSnowflakeCertificateStatus
		}
		for i, cert := range chain[:len(chain)-1] {
			if !goodCertificateStatus(entries, cert, chain[i+1], now) {
				return errSnowflakeCertificateStatus
			}
		}
	}
	return s.check()
}

// Snowflake indexes its signed OCSP cache by the DER CertID from the OCSP request.
func statusCacheKey(cert, issuer *x509.Certificate) string {
	der, err := ocsp.CreateRequest(cert, issuer, nil)
	if err != nil {
		return ""
	}
	var request struct {
		TBS struct {
			Requests []struct{ CertID asn1.RawValue }
		}
	}
	if _, err := asn1.Unmarshal(der, &request); err != nil || len(request.TBS.Requests) != 1 {
		return ""
	}
	return base64.StdEncoding.EncodeToString(request.TBS.Requests[0].CertID.FullBytes)
}

func goodCertificateStatus(entries map[string][]json.RawMessage, cert, issuer *x509.Certificate, now time.Time) bool {
	key := statusCacheKey(cert, issuer)
	entry := entries[key]
	if key == "" || len(entry) != 2 {
		return false
	}
	var encoded string
	if err := json.Unmarshal(entry[1], &encoded); err != nil {
		return false
	}
	der, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return false
	}
	status, err := ocsp.ParseResponseForCert(der, cert, issuer)
	if err != nil || status.Status != ocsp.Good ||
		status.ThisUpdate.IsZero() || status.ProducedAt.IsZero() ||
		status.ThisUpdate.After(now.Add(5*time.Minute)) || status.ProducedAt.After(now.Add(5*time.Minute)) ||
		!status.NextUpdate.After(now) || !status.NextUpdate.After(status.ThisUpdate) {
		return false
	}
	responder := status.Certificate
	return responder == nil || responder.Equal(issuer) ||
		(bytes.Equal(responder.RawIssuer, issuer.RawSubject) &&
			slices.Contains(responder.ExtKeyUsage, x509.ExtKeyUsageOCSPSigning) &&
			len(responder.UnhandledCriticalExtensions) == 0 &&
			(responder.KeyUsage == 0 || responder.KeyUsage&x509.KeyUsageDigitalSignature != 0) &&
			!now.Before(responder.NotBefore) && !now.After(responder.NotAfter))
}
