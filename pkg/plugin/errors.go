package plugin

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"

	"github.com/segmentio/kafka-go"

	"github.com/hoptical/grafana-kafka-datasource/pkg/kafka_client"
)

const requestTimedOutMessage = "Request timed out"

// kafkaErrorMessage maps a Kafka client error to a fixed message that is safe to
// return to users. The error text can carry broker addresses and other details
// of the deployment, so callers log it and never return it.
func kafkaErrorMessage(err error, timeoutMsg, fallbackMsg string) string {
	switch {
	case errors.Is(err, kafka_client.ErrClientInit):
		return "Invalid Kafka connection settings"
	// Authentication comes before the network checks: fetching a token or a
	// Kerberos ticket can itself fail with a network error.
	case errors.Is(err, kafka_client.ErrOAuthTokenEndpoint):
		return "OAuth token endpoint URL must not contain credentials, query parameters or fragments"
	case errors.Is(err, kafka_client.ErrOAuthToken):
		return "Could not get an OAuth token"
	case errors.Is(err, kafka_client.ErrKerberos):
		return "Kerberos authentication failed"
	case errors.Is(err, kafka.SASLAuthenticationFailed),
		errors.Is(err, kafka.UnsupportedSASLMechanism),
		errors.Is(err, kafka.IllegalSASLState):
		return "Kafka authentication failed"
	case errors.Is(err, kafka.TopicAuthorizationFailed),
		errors.Is(err, kafka.ClusterAuthorizationFailed):
		return "Not authorized to access the Kafka cluster"
	case isTLSError(err):
		return "TLS connection to the Kafka brokers failed"
	case isNetworkError(err):
		return "Could not reach the Kafka brokers"
	case errors.Is(err, context.DeadlineExceeded):
		return timeoutMsg
	default:
		return fallbackMsg
	}
}

func isTLSError(err error) bool {
	var (
		verification     *tls.CertificateVerificationError
		recordHeader     tls.RecordHeaderError
		unknownAuthority x509.UnknownAuthorityError
		hostname         x509.HostnameError
		invalidCert      x509.CertificateInvalidError
		opErr            *net.OpError
	)
	if errors.As(err, &verification) || errors.As(err, &recordHeader) ||
		errors.As(err, &unknownAuthority) || errors.As(err, &hostname) || errors.As(err, &invalidCert) {
		return true
	}
	// crypto/tls reports alerts as a net.OpError with one of these operations.
	return errors.As(err, &opErr) && (opErr.Op == "remote error" || opErr.Op == "local error")
}

// isNetworkError deliberately matches concrete types: kafka.Error and
// context.DeadlineExceeded both satisfy the net.Error interface.
func isNetworkError(err error) bool {
	var (
		opErr   *net.OpError
		dnsErr  *net.DNSError
		addrErr *net.AddrError
	)
	return errors.As(err, &opErr) || errors.As(err, &dnsErr) || errors.As(err, &addrErr) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}
