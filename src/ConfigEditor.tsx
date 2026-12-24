import React, { ChangeEvent, useEffect } from 'react';
import {
  InlineField,
  Input,
  Divider,
  SecretInput,
  Checkbox,
  SecretTextArea,
  Select,
  Tooltip,
  Icon,
  useStyles2,
} from '@grafana/ui';
import { DataSourcePluginOptionsEditorProps, GrafanaTheme2 } from '@grafana/data';
import { css } from '@emotion/css';
import { ConfigSection, DataSourceDescription } from '@grafana/plugin-ui';
import { KafkaDataSourceOptions, defaultDataSourceOptions, KafkaSecureJsonData } from './types';
import { GssapiFields } from './GssapiFields';
import { SchemaRegistryTlsFields } from './SchemaRegistryTlsFields';
import { isEqual } from 'lodash';

interface Props extends DataSourcePluginOptionsEditorProps<KafkaDataSourceOptions> {}

// Security Protocol options
const SECURITY_PROTOCOL_OPTIONS = [
  { label: 'PLAINTEXT', value: 'PLAINTEXT', description: 'No authentication or encryption' },
  { label: 'SSL', value: 'SSL', description: 'SSL encryption without SASL authentication' },
  { label: 'SASL_PLAINTEXT', value: 'SASL_PLAINTEXT', description: 'SASL authentication without encryption' },
  { label: 'SASL_SSL', value: 'SASL_SSL', description: 'SASL authentication with SSL encryption' },
];

// SASL Mechanism options
const SASL_MECHANISM_OPTIONS = [
  { label: 'PLAIN', value: 'PLAIN', description: 'Simple username/password authentication' },
  { label: 'SCRAM-SHA-256', value: 'SCRAM-SHA-256', description: 'SCRAM with SHA-256' },
  { label: 'SCRAM-SHA-512', value: 'SCRAM-SHA-512', description: 'SCRAM with SHA-512' },
  { label: 'OAUTHBEARER', value: 'OAUTHBEARER', description: 'OAuth 2.0 client credentials (KIP-255)' },
  { label: 'GSSAPI', value: 'GSSAPI', description: 'Kerberos authentication (SASL/GSSAPI)' },
];

const getStyles = (theme: GrafanaTheme2) => {
  return {
    tlsSettingsTitle: css({
      marginTop: theme.spacing(2.5),
      marginBottom: theme.spacing(1.25),
    }),
    checkboxRow: css({
      display: 'flex',
      alignItems: 'center',
      gap: theme.spacing(1),
      marginBottom: theme.spacing(1),
    }),
    checkboxLabel: css({
      fontSize: theme.typography.bodySmall.fontSize,
    }),
    infoIcon: css({
      color: theme.colors.text.secondary,
      marginLeft: theme.spacing(0.5),
    }),
    tlsNestedSection: css({
      marginLeft: theme.spacing(3.75),
    }),
  };
};

export const ConfigEditor = (props: Props) => {
  const styles = useStyles2(getStyles);
  const { options, onOptionsChange } = props;

  // Ensure default values are set once
  useEffect(() => {
    const jsonData = { ...defaultDataSourceOptions, ...options.jsonData };
    if (!isEqual(options.jsonData, jsonData)) {
      onOptionsChange({ ...options, jsonData });
    }
  }, [onOptionsChange, options]);

  const onBootstrapServersChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({ ...options, jsonData: { ...options.jsonData, bootstrapServers: event.target.value } });
  };

  const onClientIdChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({ ...options, jsonData: { ...options.jsonData, clientId: event.target.value } });
  };

  const onSecureSocksProxyChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({
      ...options,
      jsonData: { ...options.jsonData, enableSecureSocksProxy: event.target.checked },
    });
  };

  const onSaslUsernameChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({ ...options, jsonData: { ...options.jsonData, saslUsername: event.target.value } });
  };

  const onSaslPasswordChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({ ...options, secureJsonData: { ...options.secureJsonData, saslPassword: event.target.value } });
  };

  const onResetSaslPassword = () => {
    onOptionsChange({
      ...options,
      secureJsonFields: { ...options.secureJsonFields, saslPassword: false },
      secureJsonData: { ...options.secureJsonData, saslPassword: '' },
    });
  };

  const onSaslOauthTokenEndpointChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({
      ...options,
      jsonData: { ...options.jsonData, saslOauthTokenEndpoint: event.target.value },
    });
  };

  const onSaslOauthClientIdChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({ ...options, jsonData: { ...options.jsonData, saslOauthClientId: event.target.value } });
  };

  const onSaslOauthScopeChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({ ...options, jsonData: { ...options.jsonData, saslOauthScope: event.target.value } });
  };

  const onSaslOauthClientSecretChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({
      ...options,
      secureJsonData: { ...options.secureJsonData, saslOauthClientSecret: event.target.value },
    });
  };

  const onResetSaslOauthClientSecret = () => {
    onOptionsChange({
      ...options,
      secureJsonFields: { ...options.secureJsonFields, saslOauthClientSecret: false },
      secureJsonData: { ...options.secureJsonData, saslOauthClientSecret: '' },
    });
  };

  // TLS Configuration handlers
  const onTlsSkipVerifyChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({ ...options, jsonData: { ...options.jsonData, tlsSkipVerify: event.target.checked } });
  };

  const onTlsAuthWithCACertChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({ ...options, jsonData: { ...options.jsonData, tlsAuthWithCACert: event.target.checked } });
  };

  const onTlsClientAuthChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({ ...options, jsonData: { ...options.jsonData, tlsAuth: event.target.checked } });
  };

  const onServerNameChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({ ...options, jsonData: { ...options.jsonData, serverName: event.target.value } });
  };

  const onTlsCACertChange = (event: ChangeEvent<HTMLTextAreaElement>) => {
    onOptionsChange({ ...options, secureJsonData: { ...options.secureJsonData, tlsCACert: event.target.value } });
  };

  const onResetTlsCACert = () => {
    onOptionsChange({
      ...options,
      secureJsonFields: { ...options.secureJsonFields, tlsCACert: false },
      secureJsonData: { ...options.secureJsonData, tlsCACert: '' },
    });
  };

  const onTlsClientCertChange = (event: ChangeEvent<HTMLTextAreaElement>) => {
    onOptionsChange({ ...options, secureJsonData: { ...options.secureJsonData, tlsClientCert: event.target.value } });
  };

  const onResetTlsClientCert = () => {
    onOptionsChange({
      ...options,
      secureJsonFields: { ...options.secureJsonFields, tlsClientCert: false },
      secureJsonData: { ...options.secureJsonData, tlsClientCert: '' },
    });
  };

  const onTlsClientKeyChange = (event: ChangeEvent<HTMLTextAreaElement>) => {
    onOptionsChange({ ...options, secureJsonData: { ...options.secureJsonData, tlsClientKey: event.target.value } });
  };

  const onResetTlsClientKey = () => {
    onOptionsChange({
      ...options,
      secureJsonFields: { ...options.secureJsonFields, tlsClientKey: false },
      secureJsonData: { ...options.secureJsonData, tlsClientKey: '' },
    });
  };

  const onLogLevelChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({ ...options, jsonData: { ...options.jsonData, logLevel: event.target.value } });
  };

  const makeNumberChangeHandler = (key: string) => (event: ChangeEvent<HTMLInputElement>) => {
    const n = Number(event.target.value);
    const validated = Number.isFinite(n) && n >= 0 ? n : 0;
    onOptionsChange({
      ...options,
      jsonData: { ...options.jsonData, [key]: validated },
    });
  };

  const onHealthcheckTimeoutChange = makeNumberChangeHandler('healthcheckTimeout');
  const onRequestTimeoutChange = makeNumberChangeHandler('timeout');
  const onRequestFlattenMaxDepthChange = makeNumberChangeHandler('flattenMaxDepth');
  const onRequestFlattenFieldCapChange = makeNumberChangeHandler('flattenFieldCap');

  const onSchemaRegistryUrlChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({ ...options, jsonData: { ...options.jsonData, schemaRegistryUrl: event.target.value } });
  };

  const onSchemaRegistryUsernameChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({ ...options, jsonData: { ...options.jsonData, schemaRegistryUsername: event.target.value } });
  };

  const onSchemaRegistryPasswordChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({
      ...options,
      secureJsonData: { ...options.secureJsonData, schemaRegistryPassword: event.target.value },
    });
  };

  const onResetSchemaRegistryPassword = () => {
    onOptionsChange({
      ...options,
      secureJsonFields: { ...options.secureJsonFields, schemaRegistryPassword: false },
      secureJsonData: { ...options.secureJsonData, schemaRegistryPassword: '' },
    });
  };

  const jsonData = { ...defaultDataSourceOptions, ...options.jsonData };
  const secureJsonData = (options.secureJsonData || {}) as KafkaSecureJsonData;
  const { secureJsonFields } = options;

  // The URL is stored unencrypted and the backend rejects these characters.
  const isSchemaRegistryUrlInvalid = /[@?#]/.test(jsonData.schemaRegistryUrl || '');
  const isSaslOauthTokenEndpointInvalid = /[@?#]/.test(jsonData.saslOauthTokenEndpoint || '');

  const isSaslRequired = jsonData.securityProtocol === 'SASL_PLAINTEXT' || jsonData.securityProtocol === 'SASL_SSL';
  const isTlsRequired = jsonData.securityProtocol === 'SSL' || jsonData.securityProtocol === 'SASL_SSL';

  return (
    <>
      <DataSourceDescription
        dataSourceName="Kafka"
        docsLink="https://github.com/hamedkarbasi93/grafana-kafka-datasource"
        hasRequiredFields={true}
      />

      <Divider spacing={4} />

      {/* Connection Settings */}
      <ConfigSection title="Connection" description="Configure your Kafka cluster connection settings">
        <InlineField
          label="Bootstrap Servers"
          labelWidth={20}
          tooltip="Kafka bootstrap servers as CSV: host1:9092,host2:9092"
          grow
          required
        >
          <Input
            id="config-editor-bootstrap-servers"
            onChange={onBootstrapServersChange}
            value={jsonData.bootstrapServers}
            placeholder="broker1:9092,broker2:9092"
            width={40}
          />
        </InlineField>

        <InlineField label="Client ID" labelWidth={20} tooltip="Custom client identifier (optional)" grow>
          <Input
            id="config-editor-client-id"
            onChange={onClientIdChange}
            value={jsonData.clientId || ''}
            placeholder="my-kafka-client"
            width={40}
          />
        </InlineField>

        <div className={styles.checkboxRow}>
          <Checkbox
            id="config-editor-enable-secure-socks-proxy"
            value={jsonData.enableSecureSocksProxy || false}
            onChange={onSecureSocksProxyChange}
          />
          <label className={styles.checkboxLabel} htmlFor="config-editor-enable-secure-socks-proxy">
            Use Private Data Source Connect (PDC)
          </label>
          <Tooltip content="Routes Kafka broker and Schema Registry traffic through Grafana PDC. PDC must be configured and available in Grafana.">
            <span className={styles.infoIcon} aria-label="PDC connection help">
              <Icon name="info-circle" size="sm" />
            </span>
          </Tooltip>
        </div>
      </ConfigSection>

      <Divider spacing={4} />

      {/* Security Protocol */}
      <ConfigSection title="Security Protocol" description="Select and enable security layers">
        <InlineField
          label="Security Protocol"
          labelWidth={20}
          tooltip="Security protocol for Kafka connection"
          grow
          required
        >
          <Select
            options={SECURITY_PROTOCOL_OPTIONS}
            value={
              SECURITY_PROTOCOL_OPTIONS.find((opt) => opt.value === options.jsonData?.securityProtocol) ||
              SECURITY_PROTOCOL_OPTIONS[0]
            }
            onChange={(selected) => {
              const protocol = selected.value || 'PLAINTEXT';
              const updates = { ...options.jsonData, securityProtocol: protocol };

              // Set default SASL mechanism if switching to a SASL protocol and no mechanism is set
              const isSasl = protocol === 'SASL_PLAINTEXT' || protocol === 'SASL_SSL';
              if (isSasl && !updates.saslMechanisms) {
                updates.saslMechanisms = 'PLAIN';
              }

              onOptionsChange({ ...options, jsonData: updates });
            }}
            placeholder="Select security protocol"
            width={40}
          />
        </InlineField>
      </ConfigSection>

      <Divider spacing={4} />

      {/* Authentication */}
      <ConfigSection title="Authentication" description="Configure authentication settings">
        {isSaslRequired && (
          <>
            <InlineField label="SASL Mechanism" labelWidth={20} tooltip="SASL authentication mechanism" grow required>
              <Select
                options={SASL_MECHANISM_OPTIONS}
                value={
                  SASL_MECHANISM_OPTIONS.find((opt) => opt.value === jsonData.saslMechanisms) ||
                  SASL_MECHANISM_OPTIONS[0]
                }
                onChange={(selected) => {
                  const mechanism = selected.value || 'PLAIN';
                  onOptionsChange({ ...options, jsonData: { ...options.jsonData, saslMechanisms: mechanism } });
                }}
                placeholder="Select SASL mechanism"
                width={40}
              />
            </InlineField>

            {jsonData.saslMechanisms === 'OAUTHBEARER' ? (
              <>
                <InlineField
                  label="Token Endpoint"
                  labelWidth={20}
                  tooltip="OAuth 2.0 token endpoint URL used for the client_credentials grant. Do not put credentials or query parameters in the URL."
                  invalid={isSaslOauthTokenEndpointInvalid}
                  error="Remove credentials, query parameters and fragments. OAuth client credentials go in the Client ID and Client Secret fields."
                  grow
                  required
                >
                  <Input
                    id="config-editor-oauth-token-endpoint"
                    data-testid="oauth-token-endpoint"
                    onChange={onSaslOauthTokenEndpointChange}
                    value={jsonData.saslOauthTokenEndpoint || ''}
                    placeholder="https://idp.example.com/oauth2/token"
                    width={40}
                  />
                </InlineField>

                <InlineField label="Client ID" labelWidth={20} tooltip="OAuth 2.0 client identifier" grow required>
                  <Input
                    id="config-editor-oauth-client-id"
                    data-testid="oauth-client-id"
                    onChange={onSaslOauthClientIdChange}
                    value={jsonData.saslOauthClientId || ''}
                    placeholder="OAuth Client ID"
                    width={40}
                  />
                </InlineField>

                <InlineField label="Client Secret" labelWidth={20} tooltip="OAuth 2.0 client secret" grow required>
                  <SecretInput
                    id="config-editor-oauth-client-secret"
                    data-testid="oauth-client-secret"
                    isConfigured={(secureJsonFields && secureJsonFields.saslOauthClientSecret) as boolean}
                    value={secureJsonData.saslOauthClientSecret || ''}
                    placeholder="OAuth Client Secret"
                    width={40}
                    onReset={onResetSaslOauthClientSecret}
                    onChange={onSaslOauthClientSecretChange}
                  />
                </InlineField>

                <InlineField
                  label="Scope"
                  labelWidth={20}
                  tooltip="OAuth 2.0 scope requested from the token endpoint (optional)"
                  grow
                >
                  <Input
                    id="config-editor-oauth-scope"
                    data-testid="oauth-scope"
                    onChange={onSaslOauthScopeChange}
                    value={jsonData.saslOauthScope || ''}
                    placeholder="kafka"
                    width={40}
                  />
                </InlineField>
              </>
            ) : jsonData.saslMechanisms === 'GSSAPI' ? (
              <GssapiFields options={options} onOptionsChange={onOptionsChange} />
            ) : (
              <>
                <InlineField
                  label="SASL Username"
                  labelWidth={20}
                  tooltip="SASL username for authentication"
                  grow
                  required
                >
                  <Input
                    id="config-editor-sasl-username"
                    onChange={onSaslUsernameChange}
                    value={jsonData.saslUsername}
                    placeholder="SASL Username"
                    width={40}
                  />
                </InlineField>

                <InlineField
                  label="SASL Password"
                  labelWidth={20}
                  tooltip="SASL password for authentication"
                  grow
                  required
                >
                  <SecretInput
                    id="config-editor-sasl-password"
                    isConfigured={(secureJsonFields && secureJsonFields.saslPassword) as boolean}
                    value={secureJsonData.saslPassword || ''}
                    placeholder="SASL Password"
                    width={40}
                    onReset={onResetSaslPassword}
                    onChange={onSaslPasswordChange}
                  />
                </InlineField>
              </>
            )}
          </>
        )}

        {/* TLS Settings */}
        {isTlsRequired && (
          <>
            <h4 className={styles.tlsSettingsTitle}>TLS Settings</h4>

            <div className={styles.checkboxRow}>
              <Checkbox value={jsonData.tlsSkipVerify || false} onChange={onTlsSkipVerifyChange} />
              <label className={styles.checkboxLabel}>
                Skip TLS Verification
                <span
                  className={styles.infoIcon}
                  title="Skip TLS certificate validation (not recommended for production)"
                >
                  ⓘ
                </span>
              </label>
            </div>

            <div className={styles.checkboxRow}>
              <Checkbox value={jsonData.tlsAuthWithCACert || false} onChange={onTlsAuthWithCACertChange} />
              <label className={styles.checkboxLabel}>
                Self-signed Certificate
                <span className={styles.infoIcon} title="Enable if using self-signed certificates">
                  ⓘ
                </span>
              </label>
            </div>

            {jsonData.tlsAuthWithCACert && (
              <div className={styles.tlsNestedSection}>
                <InlineField
                  label="CA Certificate"
                  labelWidth={30}
                  tooltip="Certificate Authority certificate"
                  htmlFor="config-editor-tls-ca-cert"
                  interactive
                  grow
                >
                  <SecretTextArea
                    id="config-editor-tls-ca-cert"
                    isConfigured={(secureJsonFields && secureJsonFields.tlsCACert) as boolean}
                    onReset={onResetTlsCACert}
                    onChange={(e) => onTlsCACertChange(e as ChangeEvent<HTMLTextAreaElement>)}
                    placeholder="Begins with -----BEGIN CERTIFICATE-----"
                    rows={6}
                  />
                </InlineField>
              </div>
            )}

            <div className={styles.checkboxRow}>
              <Checkbox value={jsonData.tlsAuth || false} onChange={onTlsClientAuthChange} />
              <label className={styles.checkboxLabel}>
                TLS Client Authentication
                <span className={styles.infoIcon} title="Enable TLS client authentication">
                  ⓘ
                </span>
              </label>
            </div>

            {jsonData.tlsAuth && (
              <div className={styles.tlsNestedSection}>
                <InlineField label="Server Name" labelWidth={30} tooltip="Server name for TLS validation" grow required>
                  <Input
                    id="config-editor-server-name"
                    onChange={onServerNameChange}
                    value={jsonData.serverName || ''}
                    placeholder="domain.example.com"
                    width={40}
                  />
                </InlineField>

                <InlineField
                  label="Client Certificate"
                  labelWidth={30}
                  tooltip="TLS client certificate"
                  htmlFor="client-auth-client-certificate-input"
                  interactive
                  grow
                >
                  <SecretTextArea
                    id="client-auth-client-certificate-input"
                    isConfigured={(secureJsonFields && secureJsonFields.tlsClientCert) as boolean}
                    onReset={onResetTlsClientCert}
                    onChange={(e) => onTlsClientCertChange(e as ChangeEvent<HTMLTextAreaElement>)}
                    placeholder="Begins with -----BEGIN CERTIFICATE-----"
                    rows={6}
                  />
                </InlineField>

                <InlineField
                  label="Client Key"
                  labelWidth={30}
                  tooltip="TLS client private key"
                  htmlFor="config-editor-tls-client-key"
                  interactive
                  grow
                  required
                >
                  <SecretTextArea
                    id="config-editor-tls-client-key"
                    isConfigured={(secureJsonFields && secureJsonFields.tlsClientKey) as boolean}
                    onReset={onResetTlsClientKey}
                    onChange={(e) => onTlsClientKeyChange(e as ChangeEvent<HTMLTextAreaElement>)}
                    placeholder="Begins with -----BEGIN PRIVATE KEY-----"
                    rows={6}
                  />
                </InlineField>
              </div>
            )}
          </>
        )}
      </ConfigSection>

      <Divider spacing={4} />

      {/* Schema Registry Configuration */}
      <ConfigSection
        title="Schema Registry"
        description="Configure Confluent Schema Registry for Avro and Protobuf message decoding"
      >
        <InlineField
          label="Schema Registry URL"
          labelWidth={25}
          tooltip="URL of the Confluent Schema Registry (e.g., http://localhost:8081). For high availability, list several comma-separated URLs (e.g., http://sr1:8081,http://sr2:8081); the plugin fails over to the next one when an instance is unreachable. Do not put credentials or query parameters in the URL."
          invalid={isSchemaRegistryUrlInvalid}
          error="Remove credentials, query parameters and fragments. Use the Username and Password fields."
          grow
        >
          <Input
            id="config-editor-schema-registry-url"
            onChange={onSchemaRegistryUrlChange}
            value={jsonData.schemaRegistryUrl || ''}
            placeholder="http://localhost:8081"
            width={40}
          />
        </InlineField>

        <InlineField label="Username" labelWidth={25} tooltip="Schema Registry authentication username (optional)" grow>
          <Input
            id="config-editor-schema-registry-username"
            data-testid="schema-registry-username"
            onChange={onSchemaRegistryUsernameChange}
            value={jsonData.schemaRegistryUsername || ''}
            placeholder="Schema Registry username"
            width={40}
          />
        </InlineField>

        <InlineField label="Password" labelWidth={25} tooltip="Schema Registry authentication password (optional)" grow>
          <SecretInput
            id="config-editor-schema-registry-password"
            isConfigured={(secureJsonFields && secureJsonFields.schemaRegistryPassword) as boolean}
            value={secureJsonData.schemaRegistryPassword || ''}
            placeholder="Schema Registry password"
            width={40}
            onReset={onResetSchemaRegistryPassword}
            onChange={onSchemaRegistryPasswordChange}
          />
        </InlineField>

        <SchemaRegistryTlsFields options={options} onOptionsChange={onOptionsChange} />
      </ConfigSection>

      <Divider spacing={4} />
      {/* Advanced Settings */}
      <ConfigSection
        title="Advanced Settings"
        description="Additional settings for debugging and performance tuning."
        isCollapsible={true}
        isInitiallyOpen={false}
      >
        <InlineField label="Log Level" labelWidth={30} tooltip="Logging level for debugging" grow>
          <Input
            id="config-editor-log-level"
            onChange={onLogLevelChange}
            value={jsonData.logLevel}
            placeholder="debug | info | warn | error"
            width={40}
          />
        </InlineField>

        <InlineField
          label="Healthcheck Timeout (ms)"
          labelWidth={30}
          tooltip="Timeout for health check in milliseconds (non-negative values only)"
          grow
        >
          <Input
            id="config-editor-healthcheck-timeout"
            onChange={onHealthcheckTimeoutChange}
            value={jsonData.healthcheckTimeout}
            type="number"
            step={1}
            min={0}
            width={40}
          />
        </InlineField>

        <InlineField
          label="Request Timeout (ms)"
          labelWidth={30}
          tooltip="Kafka client dial and request timeout in milliseconds (0 to use default)"
          grow
        >
          <Input
            id="config-editor-request-timeout"
            onChange={onRequestTimeoutChange}
            value={jsonData.timeout}
            type="number"
            step={1}
            min={0}
            width={40}
          />
        </InlineField>

        <InlineField
          label="JSON Flatten Depth"
          labelWidth={30}
          tooltip="Depth to flatten nested JSON objects. No hard upper bound; higher values may impact performance. (Default: 5)"
          grow
        >
          <Input
            id="config-editor-flattenmaxdepth"
            onChange={onRequestFlattenMaxDepthChange}
            value={jsonData.flattenMaxDepth}
            type="number"
            step={1}
            min={1}
            width={15}
          />
        </InlineField>
        <InlineField
          label="JSON Field Limit"
          labelWidth={30}
          tooltip="Number of flattened fields to process per message. No hard upper bound; very large values can impact memory/CPU. (Default: 1000)"
          grow
        >
          <Input
            id="config-editor-flattenfieldcap"
            onChange={onRequestFlattenFieldCapChange}
            value={jsonData.flattenFieldCap}
            type="number"
            step={1}
            min={1}
            width={15}
          />
        </InlineField>
      </ConfigSection>
    </>
  );
};
