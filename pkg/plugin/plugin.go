package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/backend/instancemgmt"
	"github.com/grafana/grafana-plugin-sdk-go/backend/log"
	"github.com/grafana/grafana-plugin-sdk-go/data"
	"github.com/segmentio/kafka-go"

	"github.com/hoptical/grafana-kafka-datasource/pkg/kafka_client"
)

// streamMessageBuffer defines the capacity of the buffered channel used to fan-in
// messages from per-partition goroutines in RunStream. It provides headroom for
// short bursts (multiple partitions producing at once) without blocking readers,
// yet remains small to keep memory usage low and latency tight.
const streamMessageBuffer = 100

// Stream read/retry constants
const (
	messageReadTimeout   = 5 * time.Second        // Timeout for reading individual messages
	retryDelayAfterError = 100 * time.Millisecond // Brief pause between retries after errors
	maxSnapshotReaders   = 8                      // Bound broker load from all-partition alert queries
	maxSnapshotMessages  = 1000                   // Bound memory/CPU per alert evaluation across all partitions
)

// Defaults for JSON flattening behavior
const (
	defaultFlattenMaxDepth = 5
	defaultFlattenFieldCap = 1000
)

// KafkaClientAPI abstracts the kafka client for easier testing.
type KafkaClientAPI interface {
	NewConnection() error
	// EnsureConnection dials only when this client is not already connected.
	EnsureConnection() error
	GetTopicPartitions(ctx context.Context, topicName string) ([]int32, error)
	GetTopics(ctx context.Context, prefix string, limit int) ([]string, error)
	HealthCheck(ctx context.Context) error
	NewStreamReader(ctx context.Context, topic string, partition int32, autoOffsetReset string, lastN int32) (*kafka.Reader, error)
	// NewStreamReaderAtOffset starts a reader at an absolute partition offset.
	NewStreamReaderAtOffset(ctx context.Context, topic string, partition int32, offset int64) (*kafka.Reader, error)
	// SnapshotBounds returns the offset range selected by the query time range.
	SnapshotBounds(ctx context.Context, topic string, partition int32, from, to time.Time) (start int64, end int64, err error)
	ConsumerPull(ctx context.Context, reader *kafka.Reader, messageFormat string) (kafka_client.KafkaMessage, error)
	// SnapshotPull reads the next visible message below end; done reports that end was reached.
	SnapshotPull(ctx context.Context, reader *kafka.Reader, messageFormat string, end int64) (msg kafka_client.KafkaMessage, done bool, err error)
	Dispose()
	// Avro-related methods
	GetMessageFormat() string
	GetSchemaRegistryUrl() string
	GetSchemaRegistryUsername() string
	GetSchemaRegistryPassword() string
	GetSubjectNamingStrategy() string
}

var (
	_ backend.QueryDataHandler      = (*KafkaDatasource)(nil)
	_ backend.CheckHealthHandler    = (*KafkaDatasource)(nil)
	_ backend.StreamHandler         = (*KafkaDatasource)(nil)
	_ backend.CallResourceHandler   = (*KafkaDatasource)(nil)
	_ instancemgmt.InstanceDisposer = (*KafkaDatasource)(nil)
)

func NewKafkaInstance(ctx context.Context, s backend.DataSourceInstanceSettings) (instancemgmt.Instance, error) {
	settings, err := getDatasourceSettings(s)
	if err != nil {
		return nil, err
	}

	clients, err := newConnectionClients(ctx, s, settings.EnableSecureSocksProxy)
	if err != nil {
		return nil, err
	}

	var kc kafka_client.KafkaClient
	if clients.kafkaDialFunc == nil {
		kc = kafka_client.NewKafkaClient(*settings)
	} else {
		kc = kafka_client.NewKafkaClientWithDialFunc(*settings, clients.kafkaDialFunc)
	}
	kc.OAuthHTTPClient = clients.oauthHTTPClient
	return &KafkaDatasource{client: &kc, settings: settings, schemaRegistryHTTPClient: clients.schemaRegistryHTTPClient}, nil
}

func getDatasourceSettings(s backend.DataSourceInstanceSettings) (*kafka_client.Options, error) {
	settings := &kafka_client.Options{}

	if err := json.Unmarshal(s.JSONData, settings); err != nil {
		return nil, err
	}

	// Handle secure JSON data
	if saslPassword, exists := s.DecryptedSecureJSONData["saslPassword"]; exists {
		settings.SaslPassword = saslPassword
	}

	// OAUTHBEARER (KIP-255) client secret from secure JSON data
	if saslOauthClientSecret, exists := s.DecryptedSecureJSONData["saslOauthClientSecret"]; exists {
		settings.SaslOauthClientSecret = saslOauthClientSecret
	}

	// SASL/GSSAPI (Kerberos) password and keytab from secure JSON data
	if saslGssapiPassword, exists := s.DecryptedSecureJSONData["saslGssapiPassword"]; exists {
		settings.SaslGssapiPassword = saslGssapiPassword
	}
	if saslGssapiKeytab, exists := s.DecryptedSecureJSONData["saslGssapiKeytab"]; exists {
		settings.SaslGssapiKeytab = saslGssapiKeytab
	}

	// TLS certificate fields from secure JSON data
	if caCert, exists := s.DecryptedSecureJSONData["tlsCACert"]; exists {
		settings.TLSCACert = caCert
	}
	if clientCert, exists := s.DecryptedSecureJSONData["tlsClientCert"]; exists {
		settings.TLSClientCert = clientCert
	}
	if clientKey, exists := s.DecryptedSecureJSONData["tlsClientKey"]; exists {
		settings.TLSClientKey = clientKey
	}

	// Schema Registry authentication fields from secure JSON data
	if schemaRegistryUsername, exists := s.DecryptedSecureJSONData["schemaRegistryUsername"]; exists {
		settings.SchemaRegistryUsername = schemaRegistryUsername
	}
	if schemaRegistryPassword, exists := s.DecryptedSecureJSONData["schemaRegistryPassword"]; exists {
		settings.SchemaRegistryPassword = schemaRegistryPassword
	}

	// Parse the JSONData to handle specific field types
	var jsonData map[string]interface{}
	if err := json.Unmarshal(s.JSONData, &jsonData); err != nil {
		return nil, fmt.Errorf("failed to parse JSON data: %w", err)
	}

	// Handle boolean fields that might come as different types from JSON
	if val, exists := jsonData["tlsSkipVerify"]; exists {
		if b, ok := val.(bool); ok {
			settings.TLSSkipVerify = b
		} else if str, ok := val.(string); ok && str == "true" {
			settings.TLSSkipVerify = true
		}
	}

	if val, exists := jsonData["tlsAuthWithCACert"]; exists {
		if b, ok := val.(bool); ok {
			settings.TLSAuthWithCACert = b
		} else if str, ok := val.(string); ok && str == "true" {
			settings.TLSAuthWithCACert = true
		}
	}

	if val, exists := jsonData["tlsAuth"]; exists {
		if b, ok := val.(bool); ok {
			settings.TLSAuth = b
		} else if str, ok := val.(string); ok && str == "true" {
			settings.TLSAuth = true
		}
	}

	// Validate and set JSON flattening parameters with proper bounds
	if settings.FlattenMaxDepth == 0 {
		settings.FlattenMaxDepth = defaultFlattenMaxDepth
	} else if settings.FlattenMaxDepth < 1 {
		settings.FlattenMaxDepth = 1
	}

	if settings.FlattenFieldCap == 0 {
		settings.FlattenFieldCap = defaultFlattenFieldCap
	} else if settings.FlattenFieldCap < 1 {
		settings.FlattenFieldCap = 1
	}

	return settings, nil
}

type KafkaDatasource struct {
	client                   KafkaClientAPI
	settings                 *kafka_client.Options
	schemaRegistryHTTPClient *http.Client
}

func (d *KafkaDatasource) Dispose() { d.client.Dispose() }

// NewWithClient allows injecting a custom KafkaClientAPI (primarily for tests).
func NewWithClient(c KafkaClientAPI, schemaRegistryHTTPClient ...*http.Client) *KafkaDatasource {
	var httpClient *http.Client
	if len(schemaRegistryHTTPClient) > 0 {
		httpClient = schemaRegistryHTTPClient[0]
	}
	return &KafkaDatasource{
		client:                   c,
		schemaRegistryHTTPClient: httpClient,
		settings: &kafka_client.Options{
			FlattenMaxDepth: defaultFlattenMaxDepth,
			FlattenFieldCap: defaultFlattenFieldCap,
		},
	}
}

func (d *KafkaDatasource) QueryData(ctx context.Context, req *backend.QueryDataRequest) (*backend.QueryDataResponse, error) {
	log.DefaultLogger.Debug("QueryData called", "queries", len(req.Queries))

	response := backend.NewQueryDataResponse()

	for _, q := range req.Queries {
		res := d.query(ctx, req.PluginContext, q)

		response.Responses[q.RefID] = res
	}

	return response, nil
}

type queryModel struct {
	Topic           string      `json:"topicName"`
	Partition       interface{} `json:"partition"` // Can be int32 or "all"
	AutoOffsetReset string      `json:"autoOffsetReset"`
	TimestampMode   string      `json:"timestampMode"`
	LastN           int32       `json:"lastN"`
	// Avro Configuration
	MessageFormat    string `json:"messageFormat"`
	AvroSchemaSource string `json:"avroSchemaSource"`
	AvroSchema       string `json:"avroSchema"`
	// Protobuf Configuration
	ProtobufSchemaSource string `json:"protobufSchemaSource"`
	ProtobufSchema       string `json:"protobufSchema"`
	// Key Configuration
	KeyFormat string `json:"keyFormat"` // "none", "string", or "json"
	// Line Protocol Configuration
	LineProtocolTimestampPrecision string `json:"lineProtocolTimestampPrecision"`
	LineProtocolMeasurements       string `json:"lineProtocolMeasurements"`
	LineProtocolFields             string `json:"lineProtocolFields"`
	LineProtocolTags               string `json:"lineProtocolTags"`
	// Metadata
	RefID string `json:"refId"`
	Alias string `json:"alias"`
	// SelectedField is the numeric payload field Grafana Alerting should
	// evaluate. QueryData always returns time-series-wide frames (string
	// labels and Kafka offset/partition metadata are dropped). When empty,
	// every remaining numeric field is kept.
	SelectedField string `json:"selectedField"`
}

const (
	maxSnapshotLastN       = int32(1000)
	defaultSnapshotTimeout = 2 * time.Second
)

func streamConfigFromQuery(qm queryModel) *StreamConfig {
	streamConfig := &StreamConfig{
		MessageFormat:                  qm.MessageFormat,
		AvroSchemaSource:               qm.AvroSchemaSource,
		AvroSchema:                     qm.AvroSchema,
		ProtobufSchemaSource:           qm.ProtobufSchemaSource,
		ProtobufSchema:                 qm.ProtobufSchema,
		AutoOffsetReset:                qm.AutoOffsetReset,
		TimestampMode:                  qm.TimestampMode,
		LastN:                          qm.LastN,
		KeyFormat:                      qm.KeyFormat,
		RefID:                          qm.RefID,
		Alias:                          qm.Alias,
		LineProtocolTimestampPrecision: qm.LineProtocolTimestampPrecision,
		LineProtocolMeasurements:       qm.LineProtocolMeasurements,
		LineProtocolFields:             qm.LineProtocolFields,
		LineProtocolTags:               qm.LineProtocolTags,
	}
	if streamConfig.LineProtocolTimestampPrecision == "" {
		streamConfig.LineProtocolTimestampPrecision = "auto"
	}
	if streamConfig.MessageFormat == "" {
		streamConfig.MessageFormat = "json"
	}
	if streamConfig.AvroSchemaSource == "" {
		streamConfig.AvroSchemaSource = "schemaRegistry"
	}
	if streamConfig.ProtobufSchemaSource == "" {
		streamConfig.ProtobufSchemaSource = "schemaRegistry"
	}
	if streamConfig.AutoOffsetReset == "" {
		streamConfig.AutoOffsetReset = "latest"
	}
	if streamConfig.TimestampMode == "" {
		streamConfig.TimestampMode = "message"
	}
	if streamConfig.KeyFormat == "" {
		streamConfig.KeyFormat = "none"
	}
	return streamConfig
}

// snapshotMessageCap bounds an alerting read. The query time range selects the
// window; latest, last-N, and earliest stay dashboard streaming controls.
func snapshotMessageCap() int32 {
	return maxSnapshotLastN
}

func snapshotTimeout(settings *kafka_client.Options) time.Duration {
	if settings != nil && settings.Timeout > 0 {
		return time.Duration(settings.Timeout) * time.Millisecond
	}
	return defaultSnapshotTimeout
}

type contextRoundTripper struct {
	ctx  context.Context
	base http.RoundTripper
}

func (rt contextRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return rt.base.RoundTrip(req.Clone(rt.ctx))
}

func httpClientWithContext(client *http.Client, ctx context.Context) *http.Client {
	if client == nil {
		client = http.DefaultClient
	}
	cloned := *client
	base := cloned.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	cloned.Transport = contextRoundTripper{ctx: ctx, base: base}
	return &cloned
}

func (d *KafkaDatasource) query(ctx context.Context, _ backend.PluginContext, query backend.DataQuery) backend.DataResponse {
	response := backend.DataResponse{}
	var qm queryModel
	if err := json.Unmarshal(query.JSON, &qm); err != nil {
		response.Error = err
		return response
	}

	if qm.Topic == "" {
		response.Error = errors.New("topicName is required")
		return response
	}
	if qm.MessageFormat == "lineprotocol" {
		response.Error = errors.New("line protocol is not supported for alerting yet")
		return response
	}

	if qm.RefID == "" {
		qm.RefID = query.RefID
	}

	timeout := snapshotTimeout(d.settings)
	snapCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if err := d.client.EnsureConnection(); err != nil {
		response.Error = fmt.Errorf("failed to establish Kafka connection: %w", err)
		return response
	}
	if err := snapCtx.Err(); err != nil {
		response.Error = err
		return response
	}

	streamManager := NewStreamManager(d.client, d.settings.FlattenMaxDepth, d.settings.FlattenFieldCap,
		WithSchemaRegistryHTTPClient(httpClientWithContext(d.schemaRegistryHTTPClient, snapCtx)))
	partitions, err := streamManager.ValidateAndGetPartitions(snapCtx, qm)
	if err != nil {
		response.Error = err
		return response
	}

	streamConfig := streamConfigFromQuery(qm)
	lastN := snapshotMessageCap()
	streamConfig.LastN = lastN

	log.DefaultLogger.Debug("QueryData snapshot",
		"topic", qm.Topic,
		"partitions", partitions,
		"from", query.TimeRange.From,
		"to", query.TimeRange.To,
		"messageCap", lastN,
		"timeout", timeout.String())

	messages, err := streamManager.CollectSnapshot(snapCtx, partitions, qm, streamConfig, query.TimeRange.From, query.TimeRange.To)
	if err != nil {
		response.Error = err
		return response
	}

	batcher := newFrameMicroBatcher(max(int(lastN)*len(partitions), 1))
	for _, msgWithPartition := range messages {
		frames, procErr := streamManager.ProcessMessageFramesContext(
			snapCtx,
			msgWithPartition.msg,
			msgWithPartition.partition,
			partitions,
			streamConfig,
			qm.Topic,
		)
		if procErr != nil {
			log.DefaultLogger.Error("QueryData failed to process message",
				"partition", msgWithPartition.partition,
				"offset", msgWithPartition.msg.Offset,
				"error", procErr)
			continue
		}
		if len(frames) == 0 {
			continue
		}
		ready, batchErr := batcher.AddFrames(frames)
		if batchErr != nil {
			log.DefaultLogger.Error("QueryData failed to batch frames", "error", batchErr)
			response.Frames = append(response.Frames, frames...)
			continue
		}
		response.Frames = append(response.Frames, ready...)
	}
	response.Frames = append(response.Frames, batcher.Flush()...)
	response.Frames = wideSeriesForAlerting(response.Frames, strings.TrimSpace(qm.SelectedField))
	if len(messages) > 0 && strings.TrimSpace(qm.SelectedField) != "" &&
		!framesHaveField(response.Frames, strings.TrimSpace(qm.SelectedField)) {
		response.Error = fmt.Errorf("selectedField %q was not found in the snapshot", qm.SelectedField)
	}
	return response
}

func wideSeriesForAlerting(frames data.Frames, selectedField string) data.Frames {
	out := make(data.Frames, 0, len(frames))
	for _, fr := range frames {
		if fr == nil {
			continue
		}
		fields := make([]*data.Field, 0, len(fr.Fields))
		for _, f := range fr.Fields {
			if f == nil {
				continue
			}
			name := f.Name
			if name == "offset" || name == "partition" {
				continue
			}
			ft := f.Type()
			if ft.Time() || ft == data.FieldTypeString || ft == data.FieldTypeNullableString ||
				ft == data.FieldTypeBool || ft == data.FieldTypeNullableBool {
				fields = append(fields, f)
				continue
			}
			if !ft.Numeric() {
				continue
			}
			if selectedField != "" && name != selectedField {
				continue
			}
			fields = append(fields, f)
		}
		if !frameHasTimeAndNumeric(fields) {
			continue
		}
		nf := data.NewFrame(fr.Name, fields...)
		nf.RefID = fr.RefID
		if nf.TimeSeriesSchema().Type == data.TimeSeriesTypeLong {
			wide, err := data.LongToWide(nf, nil)
			if err != nil {
				log.DefaultLogger.Error("QueryData failed to convert alerting frame to wide series", "error", err)
				continue
			}
			nf = wide
		}
		if nf.Meta == nil {
			nf.Meta = &data.FrameMeta{}
		}
		nf.Meta.Type = data.FrameTypeTimeSeriesWide
		out = append(out, nf)
	}
	return out
}

func frameHasTimeAndNumeric(fields []*data.Field) bool {
	hasTime, hasNumeric := false, false
	for _, f := range fields {
		if f == nil {
			continue
		}
		if f.Type().Time() {
			hasTime = true
		}
		if f.Type().Numeric() {
			hasNumeric = true
		}
	}
	return hasTime && hasNumeric
}

func framesHaveField(frames data.Frames, name string) bool {
	for _, fr := range frames {
		if fr == nil {
			continue
		}
		for _, f := range fr.Fields {
			if f != nil && f.Name == name {
				return true
			}
		}
	}
	return false
}

func (d *KafkaDatasource) CallResource(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	log.DefaultLogger.Debug("CallResource called", "path", req.Path, "method", req.Method)
	if req.Path == "partitions" && req.Method == "GET" {
		return d.handleGetPartitions(ctx, req, sender)
	}
	if req.Path == "topics" && req.Method == "GET" {
		return d.handleSearchTopics(ctx, req, sender)
	}
	if req.Path == "validate-schema-registry" && req.Method == "GET" {
		return d.handleValidateSchemaRegistry(ctx, req, sender)
	}
	if req.Path == "validate-avro-schema" && req.Method == "POST" {
		return d.handleValidateAvroSchema(ctx, req, sender)
	}
	if req.Path == "validate-protobuf-schema" && req.Method == "POST" {
		return d.handleValidateProtobufSchema(ctx, req, sender)
	}
	return sendJSON(sender, 404, map[string]string{"error": "Not found"})
}

func sendJSON(sender backend.CallResourceResponseSender, status int, body interface{}) error {
	b, err := json.Marshal(body)
	if err != nil {
		return sender.Send(&backend.CallResourceResponse{
			Status:  500,
			Body:    []byte(`{"error": "Failed to marshal response"}`),
			Headers: map[string][]string{"Content-Type": {"application/json"}},
		})
	}
	return sender.Send(&backend.CallResourceResponse{
		Status:  status,
		Body:    b,
		Headers: map[string][]string{"Content-Type": {"application/json"}},
	})
}

func (d *KafkaDatasource) handleGetPartitions(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	// Parse URL to get query parameters
	parsedURL, err := url.Parse(req.URL)
	if err != nil {
		return sendJSON(sender, 400, map[string]string{"error": "Invalid URL"})
	}

	topicName := parsedURL.Query().Get("topic")
	if topicName == "" {
		return sendJSON(sender, 400, map[string]string{"error": "topic parameter is required"})
	}

	if err := d.client.NewConnection(); err != nil {
		log.DefaultLogger.Error("Failed to create connection", "error", err)
		return sendJSON(sender, 500, map[string]string{"error": kafkaErrorMessage(err, requestTimedOutMessage, "Failed to connect")})
	}
	partitions, err := d.client.GetTopicPartitions(ctx, topicName)
	if err != nil {
		log.DefaultLogger.Error("Failed to get partitions", "topic", topicName, "error", err)
		// Classify not-found using sentinel error from client
		if errors.Is(err, kafka_client.ErrTopicNotFound) {
			return sendJSON(sender, 404, map[string]string{"error": fmt.Sprintf("topic %s not found", topicName)})
		}
		return sendJSON(sender, 500, map[string]string{"error": kafkaErrorMessage(err, requestTimedOutMessage, "Failed to get partitions")})
	}

	return sendJSON(sender, 200, map[string]interface{}{"partitions": partitions, "topic": topicName})
}

func (d *KafkaDatasource) handleSearchTopics(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	// Parse URL to get query parameters
	parsedURL, err := url.Parse(req.URL)
	if err != nil {
		return sendJSON(sender, 400, map[string]string{"error": "Invalid URL"})
	}
	prefix := parsedURL.Query().Get("prefix")
	limitStr := parsedURL.Query().Get("limit")
	limit := 5 // Default limit
	if limitStr != "" {
		if parsedLimit, err := strconv.Atoi(limitStr); err == nil && parsedLimit > 0 {
			limit = parsedLimit
		}
	}
	if err := d.client.NewConnection(); err != nil {
		log.DefaultLogger.Error("Failed to create connection", "error", err)
		return sendJSON(sender, 500, map[string]string{"error": kafkaErrorMessage(err, requestTimedOutMessage, "Failed to connect")})
	}
	topics, err := d.client.GetTopics(ctx, prefix, limit)
	if err != nil {
		log.DefaultLogger.Error("Failed to get topics", "prefix", prefix, "error", err)
		return sendJSON(sender, 500, map[string]string{"error": kafkaErrorMessage(err, requestTimedOutMessage, "Failed to get topics")})
	}
	log.DefaultLogger.Debug("Topic search results", "prefix", prefix, "count", len(topics))
	return sendJSON(sender, 200, map[string]interface{}{
		"topics": topics,
		"prefix": prefix,
		"limit":  limit,
	})
}

func (d *KafkaDatasource) handleValidateSchemaRegistry(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	result, err := d.ValidateSchemaRegistry(ctx)
	if err != nil {
		log.DefaultLogger.Error("Schema validation failed", "path", req.Path, "error", err)
		return sendJSON(sender, 500, map[string]string{"error": "Validation failed"})
	}

	status := 200
	if result.Status == backend.HealthStatusError {
		status = 400
	}

	return sendJSON(sender, status, map[string]interface{}{
		"status":  result.Status,
		"message": result.Message,
	})
}

func (d *KafkaDatasource) handleValidateAvroSchema(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	// Parse the request body to get the schema
	var requestBody struct {
		Schema string `json:"schema"`
	}

	if err := json.Unmarshal(req.Body, &requestBody); err != nil {
		return sendJSON(sender, 400, map[string]string{"error": "Invalid JSON in request body"})
	}

	result, err := d.ValidateAvroSchema(requestBody.Schema)
	if err != nil {
		log.DefaultLogger.Error("Schema validation failed", "path", req.Path, "error", err)
		return sendJSON(sender, 500, map[string]string{"error": "Validation failed"})
	}

	status := 200
	if result.Status == backend.HealthStatusError {
		status = 400
	}

	return sendJSON(sender, status, map[string]interface{}{
		"status":  result.Status,
		"message": result.Message,
	})
}

func (d *KafkaDatasource) handleValidateProtobufSchema(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	var requestBody struct {
		Schema string `json:"schema"`
	}

	if err := json.Unmarshal(req.Body, &requestBody); err != nil {
		return sendJSON(sender, 400, map[string]string{"error": "Invalid JSON in request body"})
	}

	result, err := d.ValidateProtobufSchema(requestBody.Schema)
	if err != nil {
		log.DefaultLogger.Error("Schema validation failed", "path", req.Path, "error", err)
		return sendJSON(sender, 500, map[string]string{"error": "Validation failed"})
	}

	status := 200
	if result.Status == backend.HealthStatusError {
		status = 400
	}

	return sendJSON(sender, status, map[string]interface{}{
		"status":  result.Status,
		"message": result.Message,
	})
}

// ValidateSchemaRegistry validates the schema registry configuration.
// When several comma-separated URLs are configured, each endpoint is probed
// individually so a partially degraded cluster is reported as such.
func (d *KafkaDatasource) ValidateSchemaRegistry(ctx context.Context) (*backend.CheckHealthResult, error) {
	schemaRegistryUrl := d.client.GetSchemaRegistryUrl()
	urls := kafka_client.ParseSchemaRegistryURLs(schemaRegistryUrl)
	if len(urls) == 0 {
		return &backend.CheckHealthResult{
			Status:  backend.HealthStatusError,
			Message: "Schema registry URL is not configured",
		}, nil
	}
	if kafka_client.ValidateSchemaRegistryURLs(schemaRegistryUrl) != nil {
		return &backend.CheckHealthResult{
			Status:  backend.HealthStatusError,
			Message: "Schema registry URL must not contain credentials, query parameters or fragments; use the Username and Password fields",
		}, nil
	}

	for _, u := range urls {
		// Parse and validate URL format
		parsedUrl, err := url.Parse(u)
		if err != nil {
			// The parse error echoes the raw URL, so only report the redacted
			// entry.
			return &backend.CheckHealthResult{
				Status:  backend.HealthStatusError,
				Message: fmt.Sprintf("Invalid schema registry URL format: %s", kafka_client.RedactSchemaRegistryURLs(u)),
			}, nil
		}

		// Check if it's a valid HTTP/HTTPS URL
		if parsedUrl.Scheme != "http" && parsedUrl.Scheme != "https" {
			return &backend.CheckHealthResult{
				Status:  backend.HealthStatusError,
				Message: "Schema registry URL must use HTTP or HTTPS protocol",
			}, nil
		}
	}

	httpClient := d.schemaRegistryHTTPClient
	if httpClient == nil {
		return &backend.CheckHealthResult{
			Status:  backend.HealthStatusError,
			Message: "HTTP client not available for Schema Registry health check",
		}, nil
	}
	httpClient = httpClientWithContext(httpClient, ctx)

	// Try to connect to each endpoint by requesting a dummy subject that likely
	// doesn't exist. A 404 (subject not found) means the endpoint works; any
	// other error indicates a connection problem.
	const testSubject = "_test_connectivity_subject_"
	failures := 0
	for _, u := range urls {
		schemaClient := kafka_client.NewSchemaRegistryClient(
			u,
			d.client.GetSchemaRegistryUsername(),
			d.client.GetSchemaRegistryPassword(),
			httpClient,
		)
		if _, err := schemaClient.GetLatestSchema(testSubject); err != nil && !isSubjectNotFoundError(err) {
			log.DefaultLogger.Error("Schema registry endpoint check failed",
				"endpoint", kafka_client.RedactSchemaRegistryURLs(u), "error", err)
			failures++
		}
	}

	switch {
	case failures == len(urls) && len(urls) == 1:
		return &backend.CheckHealthResult{
			Status:  backend.HealthStatusError,
			Message: "Cannot connect to schema registry",
		}, nil
	case failures == len(urls):
		return &backend.CheckHealthResult{
			Status:  backend.HealthStatusError,
			Message: "Cannot connect to any schema registry endpoint",
		}, nil
	case failures > 0:
		return &backend.CheckHealthResult{
			Status: backend.HealthStatusOk,
			Message: fmt.Sprintf("Schema registry is accessible (%d/%d endpoints reachable)",
				len(urls)-failures, len(urls)),
		}, nil
	}

	return &backend.CheckHealthResult{
		Status:  backend.HealthStatusOk,
		Message: "Schema registry is accessible",
	}, nil
}

// ValidateAvroSchema validates an Avro schema string
func (d *KafkaDatasource) ValidateAvroSchema(schema string) (*backend.CheckHealthResult, error) {
	if schema == "" {
		return &backend.CheckHealthResult{
			Status:  backend.HealthStatusError,
			Message: "Schema cannot be empty",
		}, nil
	}

	// Basic JSON validation
	var schemaObj interface{}
	if err := json.Unmarshal([]byte(schema), &schemaObj); err != nil {
		return &backend.CheckHealthResult{
			Status:  backend.HealthStatusError,
			Message: fmt.Sprintf("Invalid JSON format: %s", err.Error()),
		}, nil
	}

	// Check if it's a valid Avro schema structure
	schemaMap, ok := schemaObj.(map[string]interface{})
	if !ok {
		return &backend.CheckHealthResult{
			Status:  backend.HealthStatusError,
			Message: "Schema must be a JSON object",
		}, nil
	}

	// Check for required Avro schema fields
	if _, hasType := schemaMap["type"]; !hasType {
		return &backend.CheckHealthResult{
			Status:  backend.HealthStatusError,
			Message: "Avro schema must have a 'type' field",
		}, nil
	}

	// For record types, check for required fields
	if schemaType, ok := schemaMap["type"].(string); ok && schemaType == "record" {
		if _, hasName := schemaMap["name"]; !hasName {
			return &backend.CheckHealthResult{
				Status:  backend.HealthStatusError,
				Message: "Record schema must have a 'name' field",
			}, nil
		}
		if _, hasFields := schemaMap["fields"]; !hasFields {
			return &backend.CheckHealthResult{
				Status:  backend.HealthStatusError,
				Message: "Record schema must have a 'fields' field",
			}, nil
		}
	}

	return &backend.CheckHealthResult{
		Status:  backend.HealthStatusOk,
		Message: "Schema is valid",
	}, nil
}

// ValidateProtobufSchema validates a Protobuf schema string
func (d *KafkaDatasource) ValidateProtobufSchema(schema string) (*backend.CheckHealthResult, error) {
	if strings.TrimSpace(schema) == "" {
		return &backend.CheckHealthResult{
			Status:  backend.HealthStatusError,
			Message: "Schema cannot be empty",
		}, nil
	}

	if _, err := kafka_client.ParseProtobufSchema(schema); err != nil {
		return &backend.CheckHealthResult{
			Status:  backend.HealthStatusError,
			Message: fmt.Sprintf("Invalid Protobuf schema: %s", err.Error()),
		}, nil
	}

	return &backend.CheckHealthResult{
		Status:  backend.HealthStatusOk,
		Message: "Schema is valid",
	}, nil
}

// isSubjectNotFoundError reports whether the registry answered with a 404. It
// goes by the status code, because a connection error carries the host and port,
// which may contain "404" too.
func isSubjectNotFoundError(err error) bool {
	var statusErr *kafka_client.SchemaRegistryStatusError
	return errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusNotFound
}

func (d *KafkaDatasource) CheckHealth(ctx context.Context, req *backend.CheckHealthRequest) (*backend.CheckHealthResult, error) {
	var datasourceID int64 = 0
	if req.PluginContext.DataSourceInstanceSettings != nil {
		datasourceID = req.PluginContext.DataSourceInstanceSettings.ID
	}
	log.DefaultLogger.Debug("CheckHealth called", "datasourceID", datasourceID)

	var status = backend.HealthStatusOk
	var message = "Data source is working"

	if d.client == nil {
		status = backend.HealthStatusError
		message = "client not initialized"
		return &backend.CheckHealthResult{Status: status, Message: message}, nil
	}

	err := d.client.HealthCheck(ctx)
	if err != nil {
		status = backend.HealthStatusError
		message = kafkaErrorMessage(err, "Health check timed out", "Kafka health check failed")
		log.DefaultLogger.Error("Plugin health check failed.", "error", err)
	}

	return &backend.CheckHealthResult{
		Status:  status,
		Message: message,
	}, nil
}

func (d *KafkaDatasource) SubscribeStream(ctx context.Context, req *backend.SubscribeStreamRequest) (*backend.SubscribeStreamResponse, error) {
	log.DefaultLogger.Debug("SubscribeStream called", "path", req.Path)

	var qm queryModel
	err := json.Unmarshal(req.Data, &qm)
	if err != nil {
		log.DefaultLogger.Error("SubscribeStream unmarshal error", "error", err)
		return &backend.SubscribeStreamResponse{
			Status: backend.SubscribeStreamStatusPermissionDenied,
		}, err
	}

	if qm.Topic == "" {
		err := fmt.Errorf("empty topic in stream path: %q", req.Path)
		log.DefaultLogger.Error("SubscribeStream topic error", "error", err)
		return &backend.SubscribeStreamResponse{
			Status: backend.SubscribeStreamStatusPermissionDenied,
		}, err
	}

	log.DefaultLogger.Debug("SubscribeStream prepared", "topic", qm.Topic, "partition", qm.Partition)
	return &backend.SubscribeStreamResponse{Status: backend.SubscribeStreamStatusOK}, nil
}

func (d *KafkaDatasource) RunStream(ctx context.Context, req *backend.RunStreamRequest, sender *backend.StreamSender) error {
	log.DefaultLogger.Debug("RunStream called", "path", req.Path, "dataLength", len(req.Data))

	// Log the raw request data for debugging
	if len(req.Data) > 0 {
		log.DefaultLogger.Debug("RunStream raw request data", "data", string(req.Data))
	}

	var qm queryModel
	err := json.Unmarshal(req.Data, &qm)
	if err != nil {
		log.DefaultLogger.Error("RunStream unmarshal error", "error", err)
		return err
	}

	log.DefaultLogger.Debug("Parsed queryModel", "topic", qm.Topic, "partition", qm.Partition, "partitionType", fmt.Sprintf("%T", qm.Partition))

	log.DefaultLogger.Debug("Starting Kafka stream with configuration",
		"topic", qm.Topic,
		"partition", qm.Partition,
		"messageFormat", qm.MessageFormat,
		"avroSchemaSource", qm.AvroSchemaSource,
		"avroSchemaLength", len(qm.AvroSchema),
		"protobufSchemaSource", qm.ProtobufSchemaSource,
		"protobufSchemaLength", len(qm.ProtobufSchema),
		"autoOffsetReset", qm.AutoOffsetReset,
		"timestampMode", qm.TimestampMode)

	// Create connection
	if err := d.client.NewConnection(); err != nil {
		log.DefaultLogger.Error("Failed to create Kafka connection for streaming", "error", err)
		return fmt.Errorf("failed to establish Kafka connection: %w", err)
	}

	// Create stream manager and validate partitions
	streamManager := NewStreamManager(d.client, d.settings.FlattenMaxDepth, d.settings.FlattenFieldCap,
		WithSchemaRegistryHTTPClient(d.schemaRegistryHTTPClient))
	partitions, err := streamManager.ValidateAndGetPartitions(ctx, qm)
	if err != nil {
		return err
	}

	log.DefaultLogger.Debug("RunStream partitions", "topic", qm.Topic, "partitions", partitions)

	streamConfig := streamConfigFromQuery(qm)

	// Create message channel and start partition readers
	messagesCh := make(chan messageWithPartition, streamMessageBuffer)
	streamManager.StartPartitionReaders(ctx, partitions, qm, streamConfig, messagesCh)

	log.DefaultLogger.Debug("Started new stream",
		"topic", qm.Topic,
		"partitions", partitions)

	microBatchEnabled := true
	var batcher *frameMicroBatcher
	var flushTicker *time.Ticker
	var flushTickerCh <-chan time.Time
	if microBatchEnabled {
		batcher = newFrameMicroBatcher(defaultMicroBatchMaxRows)
		flushTicker = time.NewTicker(defaultMicroBatchMaxLatency)
		flushTickerCh = flushTicker.C
		defer flushTicker.Stop()
		log.DefaultLogger.Debug("RunStream micro-batching enabled",
			"maxRows", defaultMicroBatchMaxRows,
			"maxLatency", defaultMicroBatchMaxLatency.String())
	}

	sendFrames := func(frames []*data.Frame, reason string) {
		sentCount := 0
		for _, frame := range frames {
			err = sender.SendFrame(frame, data.IncludeAll)
			if err != nil {
				log.DefaultLogger.Error("Error sending frame",
					"reason", reason,
					"error", err)
				continue
			}
			sentCount++
		}
		if sentCount > 0 {
			log.DefaultLogger.Debug("Sent frames to Grafana",
				"reason", reason,
				"sentCount", sentCount,
				"frameCount", len(frames))
		}
	}

	// Main processing loop
	messageCount := 0
	for {
		select {
		case <-ctx.Done():
			if microBatchEnabled {
				sendFrames(batcher.Flush(), "context_done_flush")
			}
			log.DefaultLogger.Debug("Stream context done, finishing",
				"path", req.Path,
				"totalMessages", messageCount)
			return nil

		case <-flushTickerCh:
			if microBatchEnabled {
				sendFrames(batcher.Flush(), "ticker_flush")
			}

		case msgWithPartition := <-messagesCh:
			messageCount++
			log.DefaultLogger.Debug("Processing message from channel",
				"messageNumber", messageCount,
				"partition", msgWithPartition.partition,
				"offset", msgWithPartition.msg.Offset)

			frames, err := streamManager.ProcessMessageFrames(
				msgWithPartition.msg,
				msgWithPartition.partition,
				partitions,
				streamConfig,
				qm.Topic,
			)
			if err != nil {
				log.DefaultLogger.Error("Error processing message",
					"messageNumber", messageCount,
					"partition", msgWithPartition.partition,
					"offset", msgWithPartition.msg.Offset,
					"error", err)
				continue
			}

			if len(frames) == 0 {
				// Empty result is legitimate for line-protocol tombstones; for other
				// formats it indicates a bug since they always return a frame or error.
				if streamConfig.MessageFormat != "lineprotocol" {
					log.DefaultLogger.Warn("ProcessMessageFrames returned no frames without an error",
						"messageNumber", messageCount,
						"messageFormat", streamConfig.MessageFormat,
						"partition", msgWithPartition.partition,
						"offset", msgWithPartition.msg.Offset)
				}
				continue
			}

			if !microBatchEnabled || streamConfig.MessageFormat == "lineprotocol" {
				sendFrames(frames, "immediate")
				continue
			}

			ready, batchErr := batcher.AddFrames(frames)
			if batchErr != nil {
				log.DefaultLogger.Error("Failed to add frames to micro-batch; falling back to immediate send",
					"messageNumber", messageCount,
					"partition", msgWithPartition.partition,
					"offset", msgWithPartition.msg.Offset,
					"error", batchErr)
				sendFrames(frames, "batch_fallback")
				continue
			}

			sendFrames(ready, "row_cap_flush")
		}
	}
}

type messageWithPartition struct {
	msg       kafka_client.KafkaMessage
	partition int32
}

func (d *KafkaDatasource) PublishStream(_ context.Context, req *backend.PublishStreamRequest) (*backend.PublishStreamResponse, error) {
	log.DefaultLogger.Debug("PublishStream called",
		"path", req.Path)

	return &backend.PublishStreamResponse{
		Status: backend.PublishStreamStatusPermissionDenied,
	}, nil
}
