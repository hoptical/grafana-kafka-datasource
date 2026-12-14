import {
  CoreApp,
  DataQueryRequest,
  DataQueryResponse,
  DataSourceInstanceSettings,
  LiveChannelScope,
  ScopedVars,
} from '@grafana/data';
import { DataSourceWithBackend, getGrafanaLiveSrv, getTemplateSrv } from '@grafana/runtime';
import { Observable, merge, throwError, of } from 'rxjs';
import { catchError, startWith } from 'rxjs/operators';
import {
  KafkaDataSourceOptions,
  KafkaQuery,
  AutoOffsetReset,
  defaultQuery,
  MessageFormat,
  AvroSchemaSource,
  ProtobufSchemaSource,
  TimestampMode,
} from './types';

// Unique ID per browser page load. Appended to LAST_N channel paths so that a hard
// refresh always creates a new Grafana Live channel, forcing RunStream to restart
// and re-seek to latest-N. Without this, Grafana keeps the stream alive during the
// brief disconnect window and the new subscriber attaches to the already-drained reader.
export const PAGE_LOAD_SESSION = Math.random().toString(36).slice(2, 10);

export class DataSource extends DataSourceWithBackend<KafkaQuery, KafkaDataSourceOptions> {
  constructor(instanceSettings: DataSourceInstanceSettings<KafkaDataSourceOptions>) {
    super(instanceSettings);
  }

  getDefaultQuery(_: CoreApp): Partial<KafkaQuery> {
    return {
      topicName: '',
      ...defaultQuery,
    };
  }

  filterQuery(query: KafkaQuery): boolean {
    if (!query?.topicName) {
      return false;
    }
    return query.partition === 'all' || (typeof query.partition === 'number' && query.partition >= 0);
  }

  applyTemplateVariables(query: KafkaQuery, scopedVars: ScopedVars) {
    const templateSrv = getTemplateSrv();
    const topicName = templateSrv.replace(query.topicName, scopedVars);
    let partition: number | 'all' = query.partition;
    // Only apply template replacement if partition is a string that looks like a template variable
    if (typeof partition === 'string' && partition !== 'all') {
      const replaced = templateSrv.replace(partition, scopedVars);
      if (replaced === 'all') {
        partition = 'all';
      } else {
        const parsed = Number.parseInt(replaced, 10);
        partition = Number.isFinite(parsed) && parsed >= 0 ? parsed : 'all';
      }
    } else if (typeof partition === 'number') {
      // Apply template replacement to numeric partitions (might be from saved queries)
      const replaced = templateSrv.replace(String(partition), scopedVars);
      const parsed = Number.parseInt(replaced, 10);
      partition = Number.isFinite(parsed) && parsed >= 0 ? parsed : partition;
    }
    // Sanitize lastN only when mode is LAST_N; otherwise unset it
    let lastN: number | undefined = undefined;
    if (query.autoOffsetReset === AutoOffsetReset.LAST_N) {
      const replacedLastN = templateSrv.replace(String(query.lastN ?? ''), scopedVars);
      const parsed = Number.parseInt(replacedLastN, 10);
      const n = Number.isFinite(parsed) && parsed > 0 ? parsed : 100;
      lastN = n;
    }
    // Resolve template variables in the Line Protocol filter fields so that
    // placeholders (e.g. $host) reach the backend resolved, and so the stream
    // path hash changes when the underlying variable changes. Empty/undefined
    // values are left untouched.
    const lineProtocolMeasurements = query.lineProtocolMeasurements
      ? templateSrv.replace(query.lineProtocolMeasurements, scopedVars)
      : query.lineProtocolMeasurements;
    const lineProtocolFields = query.lineProtocolFields
      ? templateSrv.replace(query.lineProtocolFields, scopedVars)
      : query.lineProtocolFields;
    const lineProtocolTags = query.lineProtocolTags
      ? templateSrv.replace(query.lineProtocolTags, scopedVars)
      : query.lineProtocolTags;
    const selectedField = query.selectedField
      ? templateSrv.replace(query.selectedField, scopedVars)
      : query.selectedField;
    const result = {
      ...query,
      topicName,
      partition,
      lastN,
      selectedField,
      lineProtocolMeasurements,
      lineProtocolFields,
      lineProtocolTags,
      // Ensure these fields are preserved with defaults if undefined
      autoOffsetReset: query.autoOffsetReset || AutoOffsetReset.LATEST,
      messageFormat: query.messageFormat || MessageFormat.JSON,
      avroSchemaSource: query.avroSchemaSource || AvroSchemaSource.SCHEMA_REGISTRY,
      protobufSchemaSource: query.protobufSchemaSource || ProtobufSchemaSource.SCHEMA_REGISTRY,
      timestampMode: query.timestampMode || TimestampMode.Message,
    };
    return result;
  }

  query(request: DataQueryRequest<KafkaQuery>): Observable<DataQueryResponse> {
    if (this.isAlertingRequest(request)) {
      return super.query(request);
    }

    const observables = request.targets
      .filter((q): q is KafkaQuery => this.filterQuery(q as KafkaQuery))
      .map((q) => {
        const interpolatedQuery = this.applyTemplateVariables(q as KafkaQuery, request.scopedVars);
        // Build path from encoded segments without dangling dashes
        // Include all configuration parameters that should trigger stream restart
        const segments: string[] = [];
        segments.push(encodeURIComponent(String(interpolatedQuery.topicName)));
        segments.push(encodeURIComponent(String(interpolatedQuery.partition)));
        segments.push(encodeURIComponent(String(interpolatedQuery.autoOffsetReset)));
        segments.push(encodeURIComponent(String(interpolatedQuery.messageFormat || 'json')));
        segments.push(encodeURIComponent(String(interpolatedQuery.avroSchemaSource || 'schemaRegistry')));
        segments.push(encodeURIComponent(String(interpolatedQuery.protobufSchemaSource || 'schemaRegistry')));
        // Include key format so changes trigger a new path/subscription
        segments.push(encodeURIComponent(String(interpolatedQuery.keyFormat || 'none')));
        // Include timestamp mode so changes to timestamp handling trigger a new path/subscription
        segments.push(encodeURIComponent(String(interpolatedQuery.timestampMode || 'message')));
        // Include Line Protocol settings so changes to precision/filters trigger a stream restart.
        segments.push(encodeURIComponent(String(interpolatedQuery.lineProtocolTimestampPrecision || 'auto')));
        segments.push(this.generateSchemaHash(interpolatedQuery.lineProtocolMeasurements || ''));
        segments.push(this.generateSchemaHash(interpolatedQuery.lineProtocolFields || ''));
        segments.push(this.generateSchemaHash(interpolatedQuery.lineProtocolTags || ''));
        // Include a hash of the Avro schema to detect changes
        const schemaHash = interpolatedQuery.avroSchema
          ? this.generateSchemaHash(interpolatedQuery.avroSchema)
          : 'none';
        segments.push(encodeURIComponent(schemaHash));
        const protobufSchemaHash = interpolatedQuery.protobufSchema
          ? this.generateSchemaHash(interpolatedQuery.protobufSchema)
          : 'none';
        segments.push(encodeURIComponent(protobufSchemaHash));

        if (
          interpolatedQuery.autoOffsetReset === AutoOffsetReset.LAST_N &&
          typeof interpolatedQuery.lastN !== 'undefined'
        ) {
          segments.push(encodeURIComponent(String(interpolatedQuery.lastN)));
          segments.push(PAGE_LOAD_SESSION);
        }

        // Include RefID to ensure separate streams for different queries in the same panel
        segments.push(encodeURIComponent(String(interpolatedQuery.refId ?? 'no-refid')));
        // Include Alias to trigger stream restart when alias changes
        // Use a slug + hash strategy to ensure safe path characters while maintaining readability
        const alias = interpolatedQuery.alias || '';
        if (alias) {
          const slug = alias.replace(/[^a-zA-Z0-9_]/g, '').slice(0, 64);
          const hash = this.generateSchemaHash(alias);
          segments.push(slug ? `${slug}-${hash}` : hash);
        } else {
          segments.push('no-alias');
        }

        const path = segments.join('-');

        return getGrafanaLiveSrv()
          .getDataStream({
            addr: {
              scope: LiveChannelScope.DataSource,
              namespace: this.uid,
              // Grafana 12.4+ expects `stream`, while older versions use `namespace`
              stream: this.uid,
              path,
              data: interpolatedQuery,
            } as any,
          })
          .pipe(
            startWith({ data: [] }),
            catchError((err) => {
              console.error('Stream error for path:', path, 'error:', err);
              return throwError(() => ({
                message: `Error connecting to Kafka topic ${interpolatedQuery.topicName}: ${err.message}`,
                status: 'error',
              }));
            })
          );
      });

    return observables.length ? merge(...observables) : of({ data: [] });
  }

  /**
   * Grafana Alerting evaluates rules through backend QueryData, not Grafana Live.
   * Route those requests to DataSourceWithBackend.query so they hit the snapshot path.
   */
  private isAlertingRequest(request: DataQueryRequest<KafkaQuery>): boolean {
    return request.app === CoreApp.UnifiedAlerting || request.app === CoreApp.CloudAlerting;
  }

  async getTopicPartitions(topicName: string): Promise<number[]> {
    try {
      const response = await this.getResource('partitions', { topic: topicName });
      return response.partitions || [];
    } catch (err: any) {
      // Re-throw to let Grafana surface the error toast, preserving 404 messages
      throw err;
    }
  }

  async searchTopics(prefix: string, limit = 5): Promise<string[]> {
    const response = await this.getResource('topics', { prefix, limit: String(limit) });
    return response.topics || [];
  }

  async validateSchemaRegistry(): Promise<{ status: string; message: string }> {
    try {
      const response = (await this.getResource('validate-schema-registry')) as any;
      return {
        status: response.status || 'ok',
        message: response.message || 'Schema registry is accessible',
      };
    } catch (err: any) {
      return {
        status: 'error',
        message: err?.data?.message || err?.message || 'Failed to validate schema registry',
      };
    }
  }

  async validateAvroSchema(schema: string): Promise<{ status: string; message: string }> {
    try {
      const response = (await this.postResource('validate-avro-schema', { schema })) as any;
      return {
        status: response.status || 'ok',
        message: response.message || 'Schema is valid',
      };
    } catch (err: any) {
      return {
        status: 'error',
        message: err?.message || 'Failed to validate schema',
      };
    }
  }

  async validateProtobufSchema(schema: string): Promise<{ status: string; message: string }> {
    try {
      const response = (await this.postResource('validate-protobuf-schema', { schema })) as any;
      return {
        status: response.status || 'ok',
        message: response.message || 'Schema is valid',
      };
    } catch (err: any) {
      return {
        status: 'error',
        message: err?.message || 'Failed to validate schema',
      };
    }
  }

  /**
   * Generate a stable hash for schema content to detect changes
   * Uses a simple but effective hash function for schema comparison
   */
  private generateSchemaHash(schema: string): string {
    let hash = 0;
    for (let i = 0; i < schema.length; i++) {
      const char = schema.charCodeAt(i);
      hash = (hash << 5) - hash + char;
      hash = hash & hash; // Convert to 32-bit integer
    }
    // Return absolute value as base36 string for shorter, URL-safe hash
    return Math.abs(hash).toString(36);
  }
}
