package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/data"
	"github.com/hoptical/grafana-kafka-datasource/pkg/kafka_client"
	"github.com/segmentio/kafka-go"
)

type internalMockClient struct {
	schemaRegistryURL      string
	schemaRegistryUsername string
	schemaRegistryPassword string
}

func (m *internalMockClient) NewConnection() error    { return nil }
func (m *internalMockClient) EnsureConnection() error { return nil }
func (m *internalMockClient) SnapshotBounds(ctx context.Context, topic string, partition int32, from, to time.Time) (int64, int64, error) {
	return 0, 0, nil
}
func (m *internalMockClient) NewStreamReaderAtOffset(ctx context.Context, topic string, partition int32, offset int64) (*kafka.Reader, error) {
	return nil, nil
}

func (m *internalMockClient) GetTopicPartitions(ctx context.Context, topicName string) ([]int32, error) {
	return []int32{0}, nil
}

func (m *internalMockClient) GetTopics(ctx context.Context, prefix string, limit int) ([]string, error) {
	return []string{"topic-a"}, nil
}

func (m *internalMockClient) HealthCheck(ctx context.Context) error { return nil }

func (m *internalMockClient) NewStreamReader(ctx context.Context, topic string, partition int32, autoOffsetReset string, lastN int32) (*kafka.Reader, error) {
	return nil, nil
}

func (m *internalMockClient) ConsumerPull(ctx context.Context, reader *kafka.Reader, messageFormat string) (kafka_client.KafkaMessage, error) {
	return kafka_client.KafkaMessage{}, errors.New("not implemented")
}

func (m *internalMockClient) SnapshotPull(ctx context.Context, reader *kafka.Reader, messageFormat string, end int64) (kafka_client.KafkaMessage, bool, error) {
	return kafka_client.KafkaMessage{}, false, errors.New("not implemented")
}
func (m *internalMockClient) Dispose()                          {}
func (m *internalMockClient) GetMessageFormat() string          { return "json" }
func (m *internalMockClient) GetSchemaRegistryUrl() string      { return m.schemaRegistryURL }
func (m *internalMockClient) GetSchemaRegistryUsername() string { return m.schemaRegistryUsername }
func (m *internalMockClient) GetSchemaRegistryPassword() string { return m.schemaRegistryPassword }
func (m *internalMockClient) GetSubjectNamingStrategy() string  { return "recordName" }

func TestGetDatasourceSettings_ParsesSecureJSONAndBounds(t *testing.T) {
	settings, err := getDatasourceSettings(backend.DataSourceInstanceSettings{
		JSONData: []byte(`{
			"bootstrapServers": "localhost:9092",
			"enableSecureSocksProxy": true,
			"tlsSkipVerify": true,
			"tlsAuthWithCACert": true,
			"tlsAuth": true,
			"flattenMaxDepth": -2,
			"flattenFieldCap": 0
		}`),
		DecryptedSecureJSONData: map[string]string{
			"saslPassword":           "secret",
			"saslGssapiPassword":     "krb-secret",
			"saslGssapiKeytab":       "base64-keytab-content",
			"tlsCACert":              "ca-cert",
			"tlsClientCert":          "client-cert",
			"tlsClientKey":           "client-key",
			"schemaRegistryUsername": "sr-user",
			"schemaRegistryPassword": "sr-pass",
		},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !settings.TLSSkipVerify || !settings.TLSAuthWithCACert || !settings.TLSAuth {
		t.Fatalf("expected TLS boolean fields to be true")
	}
	if settings.FlattenMaxDepth != 1 {
		t.Fatalf("expected flattenMaxDepth to be clamped to 1, got %d", settings.FlattenMaxDepth)
	}
	if settings.FlattenFieldCap != defaultFlattenFieldCap {
		t.Fatalf("expected default flattenFieldCap %d, got %d", defaultFlattenFieldCap, settings.FlattenFieldCap)
	}
	if settings.SaslPassword != "secret" || settings.TLSCACert != "ca-cert" || settings.TLSClientCert != "client-cert" || settings.TLSClientKey != "client-key" {
		t.Fatalf("expected secure TLS/SASL fields to be loaded")
	}
	if settings.SaslGssapiPassword != "krb-secret" || settings.SaslGssapiKeytab != "base64-keytab-content" {
		t.Fatalf("expected secure GSSAPI fields to be loaded")
	}
	if settings.SchemaRegistryUsername != "sr-user" || settings.SchemaRegistryPassword != "sr-pass" {
		t.Fatalf("expected schema registry credentials to be loaded")
	}
	if !settings.EnableSecureSocksProxy {
		t.Fatalf("expected PDC setting to be loaded")
	}
}

func TestGetDatasourceSettings_SecretsIgnoredFromPlainJSONData(t *testing.T) {
	settings, err := getDatasourceSettings(backend.DataSourceInstanceSettings{
		JSONData: []byte(`{
			"bootstrapServers": "localhost:9092",
			"saslPassword": "leaked-password",
			"saslOauthClientSecret": "leaked-oauth-secret",
			"saslGssapiPassword": "leaked-krb-password",
			"saslGssapiKeytab": "leaked-keytab-content",
			"tlsClientKey": "leaked-client-key",
			"schemaRegistryUsername": "not-a-secret-username",
			"schemaRegistryPassword": "leaked-registry-password"
		}`),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if settings.SaslPassword != "" {
		t.Fatalf("expected SaslPassword to ignore plain JSONData, got %q", settings.SaslPassword)
	}
	if settings.SaslOauthClientSecret != "" {
		t.Fatalf("expected SaslOauthClientSecret to ignore plain JSONData, got %q", settings.SaslOauthClientSecret)
	}
	if settings.SaslGssapiPassword != "" {
		t.Fatalf("expected SaslGssapiPassword to ignore plain JSONData, got %q", settings.SaslGssapiPassword)
	}
	if settings.SaslGssapiKeytab != "" {
		t.Fatalf("expected SaslGssapiKeytab to ignore plain JSONData, got %q", settings.SaslGssapiKeytab)
	}
	if settings.TLSClientKey != "" {
		t.Fatalf("expected TLSClientKey to ignore plain JSONData, got %q", settings.TLSClientKey)
	}
	// SchemaRegistryUsername is not a secret: the Config Editor stores it in
	// plain jsonData (see ConfigEditor.tsx), so it must still round-trip here.
	if settings.SchemaRegistryUsername != "not-a-secret-username" {
		t.Fatalf("expected SchemaRegistryUsername to be read from plain JSONData, got %q", settings.SchemaRegistryUsername)
	}
	if settings.SchemaRegistryPassword != "" {
		t.Fatalf("expected SchemaRegistryPassword to ignore plain JSONData, got %q", settings.SchemaRegistryPassword)
	}
}

func TestGetDatasourceSettings_InvalidJSON(t *testing.T) {
	_, err := getDatasourceSettings(backend.DataSourceInstanceSettings{JSONData: []byte("{invalid")})
	if err == nil {
		t.Fatalf("expected JSON parse error")
	}
}

func TestSendJSON_SuccessAndMarshalFailure(t *testing.T) {
	var sent backend.CallResourceResponse
	sender := backend.CallResourceResponseSenderFunc(func(r *backend.CallResourceResponse) error {
		sent = *r
		return nil
	})

	if err := sendJSON(sender, 201, map[string]string{"ok": "true"}); err != nil {
		t.Fatalf("unexpected sendJSON error: %v", err)
	}
	if sent.Status != 201 {
		t.Fatalf("expected status 201, got %d", sent.Status)
	}
	if contentType := sent.Headers["Content-Type"]; len(contentType) == 0 || contentType[0] != "application/json" {
		t.Fatalf("expected application/json content type")
	}

	if err := sendJSON(sender, 200, map[string]interface{}{"bad": make(chan int)}); err != nil {
		t.Fatalf("unexpected sendJSON marshal-fallback error: %v", err)
	}
	if sent.Status != 500 {
		t.Fatalf("expected marshal fallback status 500, got %d", sent.Status)
	}
	if !strings.Contains(string(sent.Body), "Failed to marshal response") {
		t.Fatalf("expected marshal fallback message, got %s", string(sent.Body))
	}
}

func TestIsSubjectNotFoundError(t *testing.T) {
	notFound := &kafka_client.SchemaRegistryStatusError{StatusCode: http.StatusNotFound}
	if !isSubjectNotFoundError(fmt.Errorf("failed to get latest schema: %w", notFound)) {
		t.Fatalf("expected a wrapped 404 status to match")
	}
	for name, err := range map[string]error{
		"nil":              nil,
		"other status":     &kafka_client.SchemaRegistryStatusError{StatusCode: http.StatusUnauthorized},
		"404 in the port":  errors.New(`Get "http://127.0.0.1:40471": connection refused`),
		"unrelated errors": errors.New("connection reset"),
	} {
		if isSubjectNotFoundError(err) {
			t.Errorf("%s: expected no match for %v", name, err)
		}
	}
}

func TestValidateProtobufSchema(t *testing.T) {
	ds := NewWithClient(&internalMockClient{})

	emptyResult, err := ds.ValidateProtobufSchema("  ")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if emptyResult.Status != backend.HealthStatusError {
		t.Fatalf("expected error status for empty schema")
	}

	invalidResult, err := ds.ValidateProtobufSchema("message broken {")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if invalidResult.Status != backend.HealthStatusError {
		t.Fatalf("expected error status for invalid schema")
	}

	validResult, err := ds.ValidateProtobufSchema(`syntax = "proto3"; message T { string name = 1; }`)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if validResult.Status != backend.HealthStatusOk {
		t.Fatalf("expected ok status for valid schema")
	}
}

func TestValidateSchemaRegistry_Branches(t *testing.T) {
	t.Run("invalid scheme", func(t *testing.T) {
		ds := NewWithClient(&internalMockClient{schemaRegistryURL: "ftp://registry.example"})
		result, err := ds.ValidateSchemaRegistry(context.Background())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if result.Status != backend.HealthStatusError {
			t.Fatalf("expected error status")
		}
		if !strings.Contains(result.Message, "HTTP or HTTPS") {
			t.Fatalf("expected protocol validation message, got %q", result.Message)
		}
	})

	t.Run("URL with secrets", func(t *testing.T) {
		for _, raw := range []string{"http://user:secret@registry.example", "http://registry.example?token=secret"} {
			ds := NewWithClient(&internalMockClient{schemaRegistryURL: raw})
			result, err := ds.ValidateSchemaRegistry(context.Background())
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if result.Status != backend.HealthStatusError {
				t.Fatalf("expected error status")
			}
			if !strings.Contains(result.Message, "Username and Password") || strings.Contains(result.Message, "secret") {
				t.Fatalf("unexpected message: %q", result.Message)
			}
		}
	})

	t.Run("nil http client", func(t *testing.T) {
		ds := NewWithClient(&internalMockClient{schemaRegistryURL: "http://registry.example"})
		result, err := ds.ValidateSchemaRegistry(context.Background())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if result.Status != backend.HealthStatusError {
			t.Fatalf("expected error status")
		}
		if !strings.Contains(result.Message, "HTTP client not available") {
			t.Fatalf("unexpected message: %q", result.Message)
		}
	})

	t.Run("connectivity success with subject not found", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "Subject not found", http.StatusNotFound)
		}))
		defer server.Close()

		ds := NewWithClient(&internalMockClient{
			schemaRegistryURL: server.URL,
		}, server.Client())
		result, err := ds.ValidateSchemaRegistry(context.Background())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if result.Status != backend.HealthStatusOk {
			t.Fatalf("expected ok status, got %v", result.Status)
		}
	})
}

func TestValidateSchemaRegistry_MultipleURLs(t *testing.T) {
	notFound := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "Subject not found", http.StatusNotFound)
	})
	up1 := httptest.NewServer(notFound)
	defer up1.Close()
	up2 := httptest.NewServer(notFound)
	defer up2.Close()
	downServer := httptest.NewServer(notFound)
	down := downServer.URL
	downServer.Close()

	tests := []struct {
		name        string
		urls        string
		wantStatus  backend.HealthStatus
		wantMessage string
	}{
		{name: "all reachable", urls: up1.URL + ", " + up2.URL, wantStatus: backend.HealthStatusOk, wantMessage: "Schema registry is accessible"},
		{name: "partially reachable", urls: down + "," + up1.URL, wantStatus: backend.HealthStatusOk, wantMessage: "1/2 endpoints reachable"},
		{name: "none reachable", urls: down + "," + down, wantStatus: backend.HealthStatusError, wantMessage: "Cannot connect to any schema registry endpoint"},
		{name: "single unreachable", urls: down, wantStatus: backend.HealthStatusError, wantMessage: "Cannot connect to schema registry"},
		{name: "one invalid scheme", urls: up1.URL + ",ftp://registry.example", wantStatus: backend.HealthStatusError, wantMessage: "HTTP or HTTPS"},
		{name: "only separators", urls: " , ", wantStatus: backend.HealthStatusError, wantMessage: "not configured"},
		{name: "malformed URL is redacted", urls: "http://example.test/s%zzecret", wantStatus: backend.HealthStatusError, wantMessage: "Invalid schema registry URL format: <invalid url>"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ds := NewWithClient(&internalMockClient{schemaRegistryURL: tt.urls}, &http.Client{})
			result, err := ds.ValidateSchemaRegistry(context.Background())
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if result.Status != tt.wantStatus {
				t.Fatalf("expected status %v, got %v (%q)", tt.wantStatus, result.Status, result.Message)
			}
			if !strings.Contains(result.Message, tt.wantMessage) {
				t.Fatalf("expected message containing %q, got %q", tt.wantMessage, result.Message)
			}
			if strings.Contains(result.Message, down) {
				t.Fatalf("message must not name the failing endpoint, got %q", result.Message)
			}
		})
	}
}

func TestCallResource_ValidateSchemaEndpoints(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "Subject not found", http.StatusNotFound)
	}))
	defer server.Close()

	ds := NewWithClient(&internalMockClient{
		schemaRegistryURL: server.URL,
	}, server.Client())

	t.Run("validate schema registry", func(t *testing.T) {
		var sent backend.CallResourceResponse
		sender := backend.CallResourceResponseSenderFunc(func(r *backend.CallResourceResponse) error { sent = *r; return nil })
		err := ds.CallResource(context.Background(), &backend.CallResourceRequest{Path: "validate-schema-registry", Method: "GET"}, sender)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if sent.Status != 200 {
			t.Fatalf("expected 200, got %d", sent.Status)
		}
	})

	t.Run("validate avro schema invalid json", func(t *testing.T) {
		var sent backend.CallResourceResponse
		sender := backend.CallResourceResponseSenderFunc(func(r *backend.CallResourceResponse) error { sent = *r; return nil })
		err := ds.CallResource(context.Background(), &backend.CallResourceRequest{Path: "validate-avro-schema", Method: "POST", Body: []byte("{")}, sender)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if sent.Status != 400 {
			t.Fatalf("expected 400, got %d", sent.Status)
		}
	})

	t.Run("validate avro schema missing type", func(t *testing.T) {
		var sent backend.CallResourceResponse
		sender := backend.CallResourceResponseSenderFunc(func(r *backend.CallResourceResponse) error { sent = *r; return nil })
		body, _ := json.Marshal(map[string]string{"schema": `{"name":"X","fields":[]}`})
		err := ds.CallResource(context.Background(), &backend.CallResourceRequest{Path: "validate-avro-schema", Method: "POST", Body: body}, sender)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if sent.Status != 400 {
			t.Fatalf("expected 400, got %d", sent.Status)
		}
	})

	t.Run("validate protobuf schema invalid json", func(t *testing.T) {
		var sent backend.CallResourceResponse
		sender := backend.CallResourceResponseSenderFunc(func(r *backend.CallResourceResponse) error { sent = *r; return nil })
		err := ds.CallResource(context.Background(), &backend.CallResourceRequest{Path: "validate-protobuf-schema", Method: "POST", Body: []byte("{")}, sender)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if sent.Status != 400 {
			t.Fatalf("expected 400, got %d", sent.Status)
		}
	})

	t.Run("validate protobuf schema valid", func(t *testing.T) {
		var sent backend.CallResourceResponse
		sender := backend.CallResourceResponseSenderFunc(func(r *backend.CallResourceResponse) error { sent = *r; return nil })
		body, _ := json.Marshal(map[string]string{"schema": `syntax = "proto3"; message T { string name = 1; }`})
		err := ds.CallResource(context.Background(), &backend.CallResourceRequest{Path: "validate-protobuf-schema", Method: "POST", Body: body}, sender)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if sent.Status != 200 {
			t.Fatalf("expected 200, got %d", sent.Status)
		}
	})
}

func TestProcessMessageToFrame_Branches(t *testing.T) {
	client := &internalMockClient{}
	fieldBuilder := NewFieldBuilder()

	t.Run("message error creates error frame", func(t *testing.T) {
		msg := kafka_client.KafkaMessage{
			Timestamp: time.Now(),
			Offset:    10,
			Error:     errors.New("decode failed"),
		}
		frame, err := ProcessMessageToFrame(client, msg, 1, []int32{0, 1}, &StreamConfig{MessageFormat: "json"}, "topic-a", 5, 100, fieldBuilder)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if frame == nil || len(frame.Fields) == 0 {
			t.Fatalf("expected non-empty frame")
		}
		if !frameHasField(frame, "error") {
			t.Fatalf("expected error field in frame")
		}
	})

	t.Run("json decode failure returns error frame", func(t *testing.T) {
		msg := kafka_client.KafkaMessage{
			RawValue:  []byte("{bad-json"),
			Timestamp: time.Now(),
			Offset:    11,
			Value:     nil,
		}
		frame, err := ProcessMessageToFrame(client, msg, 0, []int32{0}, &StreamConfig{MessageFormat: "json"}, "topic-a", 5, 100, fieldBuilder)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !frameHasField(frame, "error") {
			t.Fatalf("expected error field in frame")
		}
	})

	t.Run("top-level array flattening and timestamp now", func(t *testing.T) {
		before := time.Now().Add(-1 * time.Second)
		msg := kafka_client.KafkaMessage{
			Value: []interface{}{
				map[string]interface{}{"id": 1.0, "name": "first"},
				map[string]interface{}{"id": 2.0},
			},
			Timestamp: time.Now().Add(-1 * time.Hour),
			Offset:    12,
		}
		frame, err := ProcessMessageToFrame(client, msg, 0, []int32{0}, &StreamConfig{MessageFormat: "json", TimestampMode: "now"}, "topic-a", 5, 100, fieldBuilder)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !frameHasField(frame, "item_0.id") || !frameHasField(frame, "item_0.name") || !frameHasField(frame, "item_1.id") {
			t.Fatalf("expected flattened item_* fields in frame")
		}
		timeField, ok := frame.Fields[0].At(0).(time.Time)
		if !ok {
			t.Fatalf("expected time field to be time.Time")
		}
		if timeField.Before(before) {
			t.Fatalf("expected timestampMode=now to use current time")
		}
	})

	t.Run("plaintext tombstone maps message field to null", func(t *testing.T) {
		msg := kafka_client.KafkaMessage{
			RawValue:  nil,
			Value:     nil,
			Timestamp: time.Now(),
			Offset:    13,
		}
		frame, err := ProcessMessageToFrame(client, msg, 0, []int32{0}, &StreamConfig{MessageFormat: "plaintext"}, "topic-a", 5, 100, fieldBuilder)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if !frameHasField(frame, "message") {
			t.Fatalf("expected message field in frame")
		}

		for _, field := range frame.Fields {
			if field.Name != "message" {
				continue
			}
			v := field.At(0)
			switch typed := v.(type) {
			case nil:
				// expected tombstone/null representation
			case *string:
				if typed != nil {
					t.Fatalf("expected nil message for tombstone, got %q", *typed)
				}
			default:
				t.Fatalf("expected tombstone message field to be nil, got %T (%v)", v, v)
			}
		}
	})
}

func TestSnapshotMessageCapIsIndependentOfOffsetMode(t *testing.T) {
	if snapshotMessageCap() != maxSnapshotLastN {
		t.Fatalf("snapshot cap = %d, want %d", snapshotMessageCap(), maxSnapshotLastN)
	}
}

func TestMessageInSnapshotWindow(t *testing.T) {
	from := time.Unix(1_700_000_000, 0).UTC()
	to := from.Add(time.Hour)
	include, stop := messageInSnapshotWindow(from.Add(-time.Minute), from, to)
	if include || stop {
		t.Fatalf("message before range include=%v stop=%v", include, stop)
	}
	include, stop = messageInSnapshotWindow(from.Add(time.Minute), from, to)
	if !include || stop {
		t.Fatalf("message inside range include=%v stop=%v", include, stop)
	}
	include, stop = messageInSnapshotWindow(to.Add(time.Second), from, to)
	if include || stop {
		t.Fatalf("message after range include=%v stop=%v", include, stop)
	}
}

func TestSnapshotTailStart(t *testing.T) {
	tests := []struct {
		name       string
		start      int64
		end        int64
		messageCap int32
		want       int64
	}{
		{name: "window below cap", start: 10, end: 15, messageCap: 10, want: 10},
		{name: "window above cap", start: 10, end: 30, messageCap: 5, want: 25},
		{name: "tail clamped to range start", start: 10, end: 12, messageCap: 5, want: 10},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := snapshotTailStart(tt.start, tt.end, tt.messageCap); got != tt.want {
				t.Fatalf("snapshotTailStart() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestHTTPClientWithContextCancelsSchemaRegistryRequest(t *testing.T) {
	requestStarted := make(chan struct{})
	requestCanceled := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(requestStarted)
		<-r.Context().Done()
		close(requestCanceled)
	}))
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	client := httpClientWithContext(server.Client(), ctx)
	done := make(chan error, 1)
	go func() {
		_, err := client.Get(server.URL)
		done <- err
	}()
	select {
	case <-requestStarted:
	case <-time.After(time.Second):
		t.Fatal("schema registry request did not start")
	}
	cancel()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected request cancellation error")
		}
	case <-time.After(time.Second):
		t.Fatal("schema registry request did not honor query context")
	}
	select {
	case <-requestCanceled:
	case <-time.After(time.Second):
		t.Fatal("server did not observe request cancellation")
	}
}

func frameHasField(frame *data.Frame, name string) bool {
	for _, field := range frame.Fields {
		if field.Name == name {
			return true
		}
	}
	return false
}

// Decode errors are logged and shown to dashboard viewers in error frames.
func TestDecodeAvroMessage_RejectedRegistryURLIsNotEchoed(t *testing.T) {
	client := &internalMockClient{schemaRegistryURL: "http://registry.example?token=secret"}
	sm := NewStreamManager(client, 5, 1000)

	_, err := decodeAvroMessage(sm, client, []byte{0, 0, 0, 0, 1}, &StreamConfig{AvroSchemaSource: "schemaRegistry"}, "topic")
	if !errors.Is(err, kafka_client.ErrSchemaRegistryURL) {
		t.Fatalf("expected ErrSchemaRegistryURL, got %v", err)
	}
	if strings.Contains(err.Error(), "secret") {
		t.Fatalf("error leaks URL secret: %q", err.Error())
	}
}
