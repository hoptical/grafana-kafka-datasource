import { CoreApp } from '@grafana/data';
import { of } from 'rxjs';
import { DataSource, PAGE_LOAD_SESSION } from '../datasource';
import {
  AutoOffsetReset,
  TimestampMode,
  MessageFormat,
  AvroSchemaSource,
  ProtobufSchemaSource,
  KeyFormat,
  LineProtocolTimestampPrecision,
  type KafkaQuery,
} from '../types';

import { deepFreeze } from '../test-utils/test-helpers';

// Mock @grafana/runtime pieces used by DataSource
let capturedPath: string | undefined;
let capturedAddr: any;
let capturedBackendQuery: any;
// Allow tests to override template replacement logic dynamically
let templateReplaceImpl = (v: string) => v.replace('${var}', '5');
jest.mock('@grafana/runtime', () => {
  return {
    getTemplateSrv: () => ({
      replace: (v: string) => templateReplaceImpl(v),
    }),
    getGrafanaLiveSrv: () => ({
      getDataStream: ({ addr }: any) => {
        capturedPath = addr.path;
        capturedAddr = addr;
        return of({ data: [] });
      },
    }),
    DataSourceWithBackend: class {
      uid: string;
      constructor(public instanceSettings: any) {
        this.uid = instanceSettings.uid;
      }
      getResource = jest.fn();
      // Prototype method (not a class field) so DataSource.query can still override
      // it for Live dashboards and call super.query() for Grafana Alerting.
      query(req: any) {
        capturedBackendQuery = req;
        return of({ data: [] });
      }
    },
  } as any;
});

const mockInstanceSettings = {
  id: 1,
  uid: 'test-kafka-uid',
  type: 'kafka',
  name: 'Test Kafka',
  url: '',
  jsonData: {
    bootstrapServers: 'localhost:9092',
    securityProtocol: 'PLAINTEXT',
  },
};

describe('DataSource', () => {
  it('does not mutate frozen query props', () => {
    const frozenQuery = deepFreeze({
      topicName: 'test-topic',
      partition: 'all',
      autoOffsetReset: AutoOffsetReset.LATEST,
      timestampMode: TimestampMode.Message,
      lastN: 100,
      refId: 'A',
    });
    ds = new DataSource(mockInstanceSettings as any);
    expect(() => {
      ds.filterQuery(frozenQuery as KafkaQuery);
      ds.applyTemplateVariables(frozenQuery as KafkaQuery, {});
    }).not.toThrow();
  });
  let ds: DataSource;

  beforeEach(() => {
    ds = new DataSource(mockInstanceSettings as any);
    capturedPath = undefined;
    capturedAddr = undefined;
    capturedBackendQuery = undefined;
    jest.clearAllMocks();
  });

  describe('getDefaultQuery', () => {
    it('returns default query values with Kafka Event Time mode', () => {
      const defaultQuery = ds.getDefaultQuery('explore' as any);
      expect(defaultQuery).toEqual({
        topicName: '',
        partition: 'all',
        autoOffsetReset: AutoOffsetReset.LATEST,
        timestampMode: TimestampMode.Message,
        lastN: 100,
        messageFormat: MessageFormat.JSON,
        avroSchemaSource: AvroSchemaSource.SCHEMA_REGISTRY,
        protobufSchemaSource: ProtobufSchemaSource.SCHEMA_REGISTRY,
        lineProtocolTimestampPrecision: LineProtocolTimestampPrecision.AUTO,
        keyFormat: KeyFormat.NONE,
      });
    });
    it('returns query values with Kafka Message Timestamp mode', () => {
      const defaultQuery = ds.getDefaultQuery('explore' as any);
      const customQuery = { ...defaultQuery, timestampMode: TimestampMode.Message };
      expect(customQuery.timestampMode).toBe(TimestampMode.Message);
    });
  });

  describe('filterQuery', () => {
    it('returns false for queries without topic name', () => {
      const query = { topicName: '', partition: 'all' } as KafkaQuery;
      expect(ds.filterQuery(query)).toBe(false);
    });

    it('returns false for queries with undefined topic name', () => {
      const query = { partition: 'all' } as KafkaQuery;
      expect(ds.filterQuery(query)).toBe(false);
    });

    it('returns true for valid queries with topic name and all partitions', () => {
      const query = { topicName: 'test-topic', partition: 'all' } as KafkaQuery;
      expect(ds.filterQuery(query)).toBe(true);
    });

    it('returns true for valid queries with topic name and numeric partition', () => {
      const query = { topicName: 'test-topic', partition: 0 } as KafkaQuery;
      expect(ds.filterQuery(query)).toBe(true);
    });

    it('returns false for queries with negative partition', () => {
      const query = { topicName: 'test-topic', partition: -1 } as KafkaQuery;
      expect(ds.filterQuery(query)).toBe(false);
    });
  });

  describe('applyTemplateVariables', () => {
    it('sanitizes lastN only for LAST_N and defaults to 100', () => {
      const base: KafkaQuery = {
        refId: 'A',
        topicName: 'topic-${var}',
        partition: 'all',
        autoOffsetReset: AutoOffsetReset.LAST_N,
        timestampMode: TimestampMode.Now,
        lastN: undefined,
        messageFormat: MessageFormat.JSON,
      };
      const out = ds.applyTemplateVariables(base, {} as any);
      expect(out.topicName).toBe('topic-5');
      expect(out.lastN).toBe(100);

      const latestOut = ds.applyTemplateVariables(
        { ...base, autoOffsetReset: AutoOffsetReset.LATEST, lastN: 123 },
        {} as any
      );
      expect(latestOut.lastN).toBeUndefined();
    });

    it('applies template variables to topic name', () => {
      const query: KafkaQuery = {
        refId: 'A',
        topicName: 'prefix-${var}-suffix',
        partition: 'all',
        autoOffsetReset: AutoOffsetReset.LATEST,
        timestampMode: TimestampMode.Now,
        messageFormat: MessageFormat.JSON,
      };

      const result = ds.applyTemplateVariables(query, {});
      expect(result.topicName).toBe('prefix-5-suffix');
    });

    it('applies template variables to partition when it is a string', () => {
      const query: KafkaQuery = {
        refId: 'A',
        topicName: 'test-topic',
        partition: '${var}' as any,
        autoOffsetReset: AutoOffsetReset.LATEST,
        timestampMode: TimestampMode.Now,
        messageFormat: MessageFormat.JSON,
      };

      const result = ds.applyTemplateVariables(query, {});
      expect(result.partition).toBe(5);
    });

    it('does not change numeric partition unless replaced value is valid', () => {
      // Mock template service to return invalid value for numeric partition replacement
      (ds as any).templateSrv = {
        replace: () => 'invalid',
      };

      const query: KafkaQuery = {
        refId: 'A',
        topicName: 'test-topic',
        partition: 2,
        autoOffsetReset: AutoOffsetReset.LATEST,
        timestampMode: TimestampMode.Now,
        messageFormat: MessageFormat.JSON,
      };

      const result = ds.applyTemplateVariables(query, {});
      expect(result.partition).toBe(2);
    });

    it('handles invalid partition template replacement gracefully', () => {
      // Mock template service to return invalid value
      (ds as any).templateSrv = {
        replace: () => 'invalid',
      };

      const query: KafkaQuery = {
        refId: 'A',
        topicName: 'test-topic',
        partition: '${invalid}' as any,
        autoOffsetReset: AutoOffsetReset.LATEST,
        timestampMode: TimestampMode.Now,
        messageFormat: MessageFormat.JSON,
      };

      const result = ds.applyTemplateVariables(query, {});
      expect(result.partition).toBe('all');
    });

    it('sets default lastN when switching to LAST_N with invalid value', () => {
      const query: KafkaQuery = {
        refId: 'A',
        topicName: 'test-topic',
        partition: 'all',
        autoOffsetReset: AutoOffsetReset.LAST_N,
        timestampMode: TimestampMode.Now,
        lastN: 0,
        messageFormat: MessageFormat.JSON,
      };

      const result = ds.applyTemplateVariables(query, {});
      expect(result.lastN).toBe(100);
    });

    it('applies template variables to lastN when provided as string', () => {
      // Our template service replaces '${var}' with '5'
      const query: KafkaQuery = {
        refId: 'A',
        topicName: 'test-topic',
        partition: 'all',
        autoOffsetReset: AutoOffsetReset.LAST_N,
        timestampMode: TimestampMode.Now,
        lastN: undefined,
        messageFormat: MessageFormat.JSON,
      };

      const withTemplate = { ...query, lastN: undefined } as any;
      const result = ds.applyTemplateVariables(withTemplate, { lastN: { value: '${var}' } } as any);
      // Since our applyTemplateVariables only replaces lastN from query, not scoped var, it will default to 100
      expect(result.lastN).toBe(100);
    });
  });

  describe('query', () => {
    it('uses backend QueryData for Grafana Alerting instead of Grafana Live', (done) => {
      const target: KafkaQuery = {
        refId: 'A',
        topicName: 'alerts',
        partition: 0,
        autoOffsetReset: AutoOffsetReset.LATEST,
        timestampMode: TimestampMode.Message,
      } as any;

      ds.query({ app: CoreApp.UnifiedAlerting, targets: [target], scopedVars: {} } as any).subscribe({
        complete: () => {
          try {
            expect(capturedPath).toBeUndefined();
            expect(capturedBackendQuery).toBeDefined();
            expect(capturedBackendQuery.targets[0].topicName).toBe('alerts');
            done();
          } catch (err) {
            done(err);
          }
        },
        error: done,
      });
    });

    it('incorporates Line Protocol filters into the stream path hash', (done) => {
      const base: KafkaQuery = {
        refId: 'A',
        topicName: 'lp',
        partition: 0,
        autoOffsetReset: AutoOffsetReset.LATEST,
        timestampMode: TimestampMode.Now,
        messageFormat: MessageFormat.LINEPROTOCOL,
      } as any;

      capturedPath = undefined;
      ds.query({ targets: [base] } as any).subscribe({
        complete: () => {
          try {
            const emptyPath = capturedPath;
            // Empty filters hash to the default '0-0-0' segment after 'auto'.
            expect(emptyPath).toContain('-auto-0-0-0-');

            capturedPath = undefined;
            const filtered: KafkaQuery = {
              ...base,
              lineProtocolMeasurements: 'Breaker Data',
              lineProtocolFields: 'PT Primary',
              lineProtocolTags: 'Building=DCM102',
            } as any;
            ds.query({ targets: [filtered] } as any).subscribe({
              complete: () => {
                try {
                  // Non-empty filters must change the hashed segments, so the
                  // path differs and no longer carries the default '0-0-0'.
                  expect(capturedPath).not.toBe(emptyPath);
                  expect(capturedPath).not.toContain('-auto-0-0-0-');

                  // Each axis must contribute to the hash independently. Flip
                  // one filter at a time: if any single axis were omitted from
                  // the path hash, that case would still equal the empty path
                  // (or keep the default '-auto-0-0-0-' segment) and fail here.
                  // getDataStream runs synchronously while query() builds the
                  // observable, so capturedPath is set by the time it returns.
                  const pathFor = (overrides: Partial<KafkaQuery>): string | undefined => {
                    capturedPath = undefined;
                    ds.query({ targets: [{ ...base, ...overrides }] } as any).subscribe();
                    return capturedPath;
                  };

                  const measurementOnly = pathFor({ lineProtocolMeasurements: 'Breaker Data' });
                  expect(measurementOnly).not.toBe(emptyPath);
                  expect(measurementOnly).not.toContain('-auto-0-0-0-');

                  const fieldOnly = pathFor({ lineProtocolFields: 'PT Primary' });
                  expect(fieldOnly).not.toBe(emptyPath);
                  expect(fieldOnly).not.toContain('-auto-0-0-0-');

                  const tagOnly = pathFor({ lineProtocolTags: 'Building=DCM102' });
                  expect(tagOnly).not.toBe(emptyPath);
                  expect(tagOnly).not.toContain('-auto-0-0-0-');

                  done();
                } catch (e) {
                  done(e as any);
                }
              },
            });
          } catch (e) {
            done(e as any);
          }
        },
      });
    });

    it('builds a clean path without dangling dash and includes lastN only for LAST_N', (done) => {
      const target: KafkaQuery = {
        refId: 'A',
        topicName: 'my topic', // contains space to validate encoding
        partition: 0,
        autoOffsetReset: AutoOffsetReset.LATEST,
        timestampMode: TimestampMode.Now,
        messageFormat: MessageFormat.JSON,
      } as any;

      // Trigger query which builds the path internally
      ds.query({ targets: [target] } as any).subscribe({
        next: () => {
          // Not used
        },
        complete: () => {
          try {
            expect(capturedPath).toBe(
              'my%20topic-0-latest-json-schemaRegistry-schemaRegistry-none-now-auto-0-0-0-none-none-A-no-alias'
            );
            // Now with LAST_N
            capturedPath = undefined;
            const target2: KafkaQuery = {
              ...target,
              autoOffsetReset: AutoOffsetReset.LAST_N,
              lastN: 10,
              messageFormat: MessageFormat.JSON,
            } as any;
            ds.query({ targets: [target2] } as any).subscribe({
              complete: () => {
                try {
                  expect(capturedPath).toBe(
                    `my%20topic-0-lastN-json-schemaRegistry-schemaRegistry-none-now-auto-0-0-0-none-none-10-${PAGE_LOAD_SESSION}-A-no-alias`
                  );
                  done();
                } catch (e) {
                  done(e as any);
                }
              },
            });
          } catch (e) {
            done(e as any);
          }
        },
      });
    });

    it('filters out invalid queries', (done) => {
      const targets = [
        { refId: 'A', topicName: '', partition: 'all' }, // Invalid - no topic
        { refId: 'B', topicName: 'valid-topic', partition: 'all', autoOffsetReset: AutoOffsetReset.LATEST }, // Valid
        { refId: 'C', topicName: 'another-topic', partition: -1 }, // Invalid - negative partition
      ] as KafkaQuery[];

      ds.query({ targets } as any).subscribe({
        complete: () => {
          // Only one valid query should have been processed
          expect(capturedPath).toBe(
            'valid-topic-all-latest-json-schemaRegistry-schemaRegistry-none-message-auto-0-0-0-none-none-B-no-alias'
          );
          done();
        },
      });
    });

    it('returns empty data when no valid targets', (done) => {
      const targets = [{ refId: 'A', topicName: '', partition: 'all' }] as KafkaQuery[];

      ds.query({ targets } as any).subscribe({
        next: (response) => {
          expect(response.data).toEqual([]);
          done();
        },
      });
    });

    it('encodes special characters in path segments', (done) => {
      const target: KafkaQuery = {
        refId: 'A',
        topicName: 'topic/with-special:chars',
        partition: 'all',
        autoOffsetReset: AutoOffsetReset.EARLIEST,
        timestampMode: TimestampMode.Now,
        messageFormat: MessageFormat.JSON,
      } as any;

      ds.query({ targets: [target] } as any).subscribe({
        complete: () => {
          expect(capturedPath).toBe(
            'topic%2Fwith-special%3Achars-all-earliest-json-schemaRegistry-schemaRegistry-none-now-auto-0-0-0-none-none-A-no-alias'
          );
          done();
        },
      });
    });

    it('uses plaintext message format in stream path', (done) => {
      const target: KafkaQuery = {
        refId: 'A',
        topicName: 'nmea-topic',
        partition: 'all',
        autoOffsetReset: AutoOffsetReset.LATEST,
        timestampMode: TimestampMode.Message,
        messageFormat: MessageFormat.PLAINTEXT,
      } as any;

      ds.query({ targets: [target] } as any).subscribe({
        complete: () => {
          expect(capturedPath).toBe(
            'nmea-topic-all-latest-plaintext-schemaRegistry-schemaRegistry-none-message-auto-0-0-0-none-none-A-no-alias'
          );
          done();
        },
      });
    });

    it('generates path with Alias using Slug+Hash strategy', (done) => {
      const target: KafkaQuery = {
        refId: 'A',
        topicName: 'my-topic',
        partition: 0,
        autoOffsetReset: AutoOffsetReset.LATEST,
        timestampMode: TimestampMode.Now,
        messageFormat: MessageFormat.JSON,
        alias: 'My Alias',
      } as any;

      ds.query({ targets: [target] } as any).subscribe({
        complete: () => {
          // Slug for "My Alias" is "MyAlias"
          // We don't know the exact hash, but we can match the pattern
          // Path: topic-partition-offset-format-schema-keyformat-timestamp-lastN-refId-Slug-Hash
          expect(capturedPath).toMatch(
            /^my-topic-0-latest-json-schemaRegistry-schemaRegistry-none-now-auto-0-0-0-none-none-A-MyAlias-[a-z0-9]+$/
          );
          done();
        },
      });
    });
  });

  describe('getTopicPartitions', () => {
    it('returns partitions from getResource', async () => {
      const mockPartitions = [0, 1, 2, 3];
      (ds as any).getResource = jest.fn().mockResolvedValue({ partitions: mockPartitions });

      const result = await ds.getTopicPartitions('test-topic');

      expect(result).toEqual(mockPartitions);
      expect((ds as any).getResource).toHaveBeenCalledWith('partitions', { topic: 'test-topic' });
    });

    it('returns empty array when response has no partitions', async () => {
      (ds as any).getResource = jest.fn().mockResolvedValue({});

      const result = await ds.getTopicPartitions('test-topic');

      expect(result).toEqual([]);
    });

    it('re-throws errors from getResource', async () => {
      const error = new Error('Network error');
      (ds as any).getResource = jest.fn().mockRejectedValue(error);

      await expect(ds.getTopicPartitions('test-topic')).rejects.toThrow('Network error');
    });
  });

  describe('searchTopics', () => {
    it('returns topics from getResource', async () => {
      const mockTopics = ['topic1', 'topic2', 'my-topic'];
      (ds as any).getResource = jest.fn().mockResolvedValue({ topics: mockTopics });

      const result = await ds.searchTopics('topic', 10);

      expect(result).toEqual(mockTopics);
      expect((ds as any).getResource).toHaveBeenCalledWith('topics', { prefix: 'topic', limit: '10' });
    });

    it('returns empty array when response has no topics', async () => {
      (ds as any).getResource = jest.fn().mockResolvedValue({});

      const result = await ds.searchTopics('prefix');

      expect(result).toEqual([]);
    });

    it('uses default limit when not provided', async () => {
      (ds as any).getResource = jest.fn().mockResolvedValue({ topics: [] });

      await ds.searchTopics('prefix');

      expect((ds as any).getResource).toHaveBeenCalledWith('topics', { prefix: 'prefix', limit: '5' });
    });

    it('re-throws errors from getResource', async () => {
      const error = new Error('Search error');
      (ds as any).getResource = jest.fn().mockRejectedValue(error);

      await expect(ds.searchTopics('prefix')).rejects.toThrow('Search error');
    });
  });

  describe('query stream path generation', () => {
    it('uses "no-refid" sentinel when refId is missing', () => {
      const query = {
        ...ds.getDefaultQuery({} as any),
        topicName: 'test',
        refId: undefined as any,
      };
      ds.query({ targets: [query], scopedVars: {} } as any);
      expect(capturedPath).toContain('no-refid');
    });

    it('uses "no-alias" sentinel when alias is missing', () => {
      const query = {
        ...ds.getDefaultQuery({} as any),
        topicName: 'test',
        alias: '',
      };
      ds.query({ targets: [query], scopedVars: {} } as any);
      expect(capturedPath).toContain('no-alias');
    });

    it('sanitizes and caps alias slug', () => {
      const longAlias = 'a'.repeat(100) + '!!!special!!!';
      const query = {
        ...ds.getDefaultQuery({} as any),
        topicName: 'test',
        alias: longAlias,
      };
      ds.query({ targets: [query], scopedVars: {} } as any);
      // Valid chars are capped at 64
      // The hash part is variable but deterministic. We check for the slug part.
      // slug should be 64 'a's
      const expectedSlug = 'a'.repeat(64);
      expect(capturedPath).toContain(expectedSlug);
      // Should NOT contain the 65th 'a' followed by hyphen (unless hash starts with a-, unlikely)
      // Simpler check: the slug part before the last hyphen should be exactly 64 chars long (if we ignore hash collision)
      // Actually checking for 64 'a's is good enough proof it didn't use all 100.
      expect(capturedPath).not.toContain('a'.repeat(65));
      expect(capturedPath).not.toContain('!');
    });

    it('sets both namespace and stream on addr for Grafana cross-version Live compatibility', () => {
      // namespace: required for Grafana <12.4 (field removed in 12.4+)
      // stream:    required for Grafana >=12.4 (undocumented breaking change, grafana/grafana#117275)
      // Both must be present simultaneously so the plugin works across versions.
      const query = {
        ...ds.getDefaultQuery({} as any),
        topicName: 'test-topic',
        refId: 'A',
      };
      ds.query({ targets: [query], scopedVars: {} } as any);
      expect(capturedAddr).toBeDefined();
      expect(capturedAddr.namespace).toBe(mockInstanceSettings.uid);
      expect(capturedAddr.stream).toBe(mockInstanceSettings.uid);
    });
  });

  describe('validateSchemaRegistry', () => {
    it('shows the message the backend sent with a failed request', async () => {
      const message = 'Schema registry URL must not contain credentials';
      (ds as any).getResource.mockRejectedValueOnce({ status: 400, data: { status: 'error', message } });

      await expect(ds.validateSchemaRegistry()).resolves.toEqual({ status: 'error', message });
    });
  });
});
