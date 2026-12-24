package plugin

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/segmentio/kafka-go"

	"github.com/hoptical/grafana-kafka-datasource/pkg/kafka_client"
)

func TestKafkaErrorMessage(t *testing.T) {
	dialErr := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}

	tests := []struct {
		name string
		err  error
		want string
	}{
		{"client init", fmt.Errorf("%w: %w", kafka_client.ErrClientInit, errors.New("bad CA")), "Invalid Kafka connection settings"},
		{"oauth over network", fmt.Errorf("%w: %w", kafka_client.ErrOAuthToken, dialErr), "Could not get an OAuth token"},
		{"oauth endpoint", fmt.Errorf("%w: %w", kafka_client.ErrOAuthToken, kafka_client.ErrOAuthTokenEndpoint), "OAuth token endpoint URL must not contain credentials, query parameters or fragments"},
		{"kerberos over network", fmt.Errorf("%w: %w", kafka_client.ErrKerberos, dialErr), "Kerberos authentication failed"},
		{"sasl rejected", fmt.Errorf("%w: bad password", kafka.SASLAuthenticationFailed), "Kafka authentication failed"},
		{"sasl mechanism", kafka.UnsupportedSASLMechanism, "Kafka authentication failed"},
		{"sasl state", kafka.IllegalSASLState, "Kafka authentication failed"},
		{"topic authorization", kafka.TopicAuthorizationFailed, "Not authorized to access the Kafka cluster"},
		{"cluster authorization", kafka.ClusterAuthorizationFailed, "Not authorized to access the Kafka cluster"},
		{"certificate verification", &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}, "TLS connection to the Kafka brokers failed"},
		{"unknown authority", x509.UnknownAuthorityError{}, "TLS connection to the Kafka brokers failed"},
		{"hostname mismatch", x509.HostnameError{Certificate: &x509.Certificate{}, Host: "broker"}, "TLS connection to the Kafka brokers failed"},
		{"invalid certificate", x509.CertificateInvalidError{Reason: x509.Expired}, "TLS connection to the Kafka brokers failed"},
		{"plaintext listener", tls.RecordHeaderError{Msg: "first record does not look like a TLS handshake"}, "TLS connection to the Kafka brokers failed"},
		{"tls alert", &net.OpError{Op: "remote error", Err: errors.New("tls: bad certificate")}, "TLS connection to the Kafka brokers failed"},
		{"dial", dialErr, "Could not reach the Kafka brokers"},
		{"dns", &net.DNSError{Err: "no such host", Name: "broker"}, "Could not reach the Kafka brokers"},
		{"address", &net.AddrError{Err: "missing port in address", Addr: "broker"}, "Could not reach the Kafka brokers"},
		{"eof", io.EOF, "Could not reach the Kafka brokers"},
		{"unexpected eof", io.ErrUnexpectedEOF, "Could not reach the Kafka brokers"},
		{"deadline", context.DeadlineExceeded, "timed out"},
		{"other kafka error", kafka.LeaderNotAvailable, "fallback"},
		{"unknown", errors.New("boom"), "fallback"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wrapped := fmt.Errorf("kafka.(*Client).Metadata: %w", tt.err)
			if got := kafkaErrorMessage(wrapped, "timed out", "fallback"); got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}
