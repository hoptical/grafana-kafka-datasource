import React from 'react';
import { render, screen, fireEvent } from '@testing-library/react';
import { ConfigEditor } from '../ConfigEditor';
import { defaultDataSourceOptions, type KafkaDataSourceOptions, type KafkaSecureJsonData } from '../types';
import type { DataSourcePluginOptionsEditorProps } from '@grafana/data';
import { deepFreeze } from '../test-utils/test-helpers';

// Mock @grafana/ui components
jest.mock('@grafana/ui', () => ({
  InlineField: ({ children, label, required, tooltip, invalid, error }: any) => (
    <div data-testid="inline-field" aria-label={label} data-required={required} data-tooltip={tooltip}>
      {children}
      {invalid && <div role="alert">{error}</div>}
    </div>
  ),
  Tooltip: ({ children, content }: any) => (
    <span data-testid="pdc-tooltip" data-content={content}>
      {children}
    </span>
  ),
  Icon: ({ name }: any) => <span data-testid={`icon-${name}`} />,
  Input: (props: any) => <input {...props} />,
  Divider: ({ spacing }: any) => <div data-testid="divider" data-spacing={spacing} />,
  SecretInput: ({ value, onChange, onReset, isConfigured, placeholder, id }: any) => (
    <div>
      <input id={id} value={value} onChange={onChange} placeholder={placeholder} data-testid="secret-input" />
      {isConfigured && (
        <button onClick={onReset} data-testid="reset-button">
          Reset
        </button>
      )}
    </div>
  ),
  Checkbox: ({ value, onChange, ...props }: any) => (
    <input type="checkbox" checked={value} onChange={onChange} data-testid="checkbox" {...props} />
  ),
  SecretTextArea: ({ value, onChange, onReset, isConfigured, placeholder, id, rows }: any) => (
    <div>
      <textarea
        id={id}
        value={value}
        onChange={onChange}
        placeholder={placeholder}
        rows={rows}
        data-testid="secret-textarea"
      />
      {isConfigured && (
        <button onClick={onReset} data-testid="reset-textarea-button">
          Reset
        </button>
      )}
    </div>
  ),
  TextArea: (props: any) => <textarea {...props} />,
  RadioButtonGroup: ({ options, value, onChange, ...rest }: any) => (
    <select
      {...rest}
      value={value ?? ''}
      onChange={(e) => {
        const selected = options.find((opt: any) => String(opt.value) === e.target.value);
        if (selected && onChange) {
          onChange(selected.value);
        }
      }}
    >
      {options?.map((option: any) => (
        <option key={option.value} value={String(option.value)}>
          {option.label}
        </option>
      ))}
    </select>
  ),
  Select: ({ value, onChange, options, placeholder }: any) => (
    <select
      value={value?.value ? String(value.value) : ''}
      onChange={(e) => {
        const selectedOption = options.find((opt: any) => String(opt.value) === e.target.value);
        if (selectedOption && onChange) {
          onChange(selectedOption);
        }
      }}
      data-testid="select"
    >
      <option value="">{placeholder}</option>
      {options?.map((option: any) => (
        <option key={option.value} value={String(option.value)}>
          {option.label}
        </option>
      ))}
    </select>
  ),
  useStyles2: jest.fn((getStyles: any) => {
    const mockTheme: any = {
      spacing: (value: number) => `${value * 8}px`,
      colors: {
        background: { primary: '#fff', secondary: '#f5f5f5' },
        border: { medium: '#ccc', weak: '#e0e0e0' },
        text: { primary: '#000', secondary: '#666' },
        success: { text: '#28a745' },
      },
      typography: {
        bodySmall: { fontSize: '12px' },
        fontFamilyMonospace: 'monospace',
      },
      shape: { radius: { default: '4px' } },
      shadows: { z2: '0 2px 8px rgba(0,0,0,0.2)' },
      zIndex: { dropdown: 1000 },
    };
    return getStyles(mockTheme);
  }),
}));

// Mock @grafana/plugin-ui components
jest.mock('@grafana/plugin-ui', () => ({
  ConfigSection: ({ title, description, children, isCollapsible, isInitiallyOpen }: any) => (
    <div
      data-testid="config-section"
      data-title={title}
      data-collapsible={isCollapsible}
      data-initially-open={isInitiallyOpen}
    >
      <h3>{title}</h3>
      {description && <p>{description}</p>}
      {children}
    </div>
  ),
  DataSourceDescription: ({ dataSourceName, docsLink, hasRequiredFields }: any) => (
    <div
      data-testid="datasource-description"
      data-name={dataSourceName}
      data-docs={docsLink}
      data-required={hasRequiredFields}
    >
      Data source: {dataSourceName}
    </div>
  ),
}));

// Mock lodash
jest.mock('lodash', () => ({
  defaults: (obj: any, defaults: any) => ({ ...defaults, ...obj }),
  isEqual: (a: any, b: any) => JSON.stringify(a) === JSON.stringify(b),
}));

const mockOnOptionsChange = jest.fn();

const createMockOptions = (
  jsonData?: Partial<KafkaDataSourceOptions>,
  secureJsonData?: Partial<KafkaSecureJsonData>,
  secureJsonFields?: any,
  freeze = false
): DataSourcePluginOptionsEditorProps<KafkaDataSourceOptions>['options'] => {
  const options = {
    id: 1,
    uid: 'test-uid',
    orgId: 1,
    name: 'Test Kafka',
    type: 'kafka',
    access: 'proxy',
    url: '',
    basicAuth: false,
    basicAuthUser: '',
    database: '',
    user: '',
    isDefault: false,
    readOnly: false,
    withCredentials: false,
    typeName: 'kafka',
    typeLogoUrl: '',
    jsonData: { ...defaultDataSourceOptions, ...jsonData } as KafkaDataSourceOptions,
    secureJsonData: secureJsonData || {},
    secureJsonFields: secureJsonFields || {},
    version: 1,
  };
  return freeze ? deepFreeze(options) : options;
};

const renderConfigEditor = (
  jsonData?: Partial<KafkaDataSourceOptions>,
  secureJsonData?: Partial<KafkaSecureJsonData>,
  secureJsonFields?: any
) => {
  const options = createMockOptions(jsonData, secureJsonData, secureJsonFields);
  return render(<ConfigEditor options={options} onOptionsChange={mockOnOptionsChange} />);
};

beforeEach(() => {
  jest.clearAllMocks();
});

describe('ConfigEditor', () => {
  it('does not mutate frozen props', () => {
    const frozenOptions = createMockOptions({}, {}, {}, true);
    expect(() => {
      render(<ConfigEditor options={frozenOptions} onOptionsChange={mockOnOptionsChange} />);
    }).not.toThrow();
  });
  it('renders data source description', () => {
    renderConfigEditor();
    expect(screen.getByTestId('datasource-description')).toBeInTheDocument();
    expect(screen.getByText('Data source: Kafka')).toBeInTheDocument();
  });

  it('renders connection section with bootstrap servers and client ID', () => {
    renderConfigEditor();
    expect(screen.getByPlaceholderText('broker1:9092,broker2:9092')).toBeInTheDocument();
    expect(screen.getByPlaceholderText('my-kafka-client')).toBeInTheDocument();
  });

  it('calls onOptionsChange when bootstrap servers change', () => {
    renderConfigEditor();
    const input = screen.getByPlaceholderText('broker1:9092,broker2:9092');

    fireEvent.change(input, { target: { value: 'localhost:9092' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          bootstrapServers: 'localhost:9092',
        }),
      })
    );
  });

  it('calls onOptionsChange when client ID changes', () => {
    renderConfigEditor();
    const input = screen.getByPlaceholderText('my-kafka-client');

    fireEvent.change(input, { target: { value: 'test-client' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          clientId: 'test-client',
        }),
      })
    );
  });

  it('calls onOptionsChange when PDC is enabled', () => {
    renderConfigEditor();
    const checkbox = screen.getAllByTestId('checkbox')[0];

    expect(screen.getByTestId('pdc-tooltip')).toHaveAttribute(
      'data-content',
      'Routes Kafka broker and Schema Registry traffic through Grafana PDC. PDC must be configured and available in Grafana.'
    );

    fireEvent.click(checkbox);

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          enableSecureSocksProxy: true,
        }),
      })
    );
  });

  it('calls onOptionsChange when security protocol changes', () => {
    renderConfigEditor();
    const select = screen.getByTestId('select');

    fireEvent.change(select, { target: { value: 'SASL_PLAINTEXT' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          securityProtocol: 'SASL_PLAINTEXT',
        }),
      })
    );
  });

  it('defaults SASL mechanism to PLAIN when switching to SASL_PLAINTEXT and mechanism is empty', () => {
    // Start with PLAINTEXT (no SASL mechanism set)
    renderConfigEditor({ securityProtocol: 'PLAINTEXT' });
    const select = screen.getByTestId('select');

    fireEvent.change(select, { target: { value: 'SASL_PLAINTEXT' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          securityProtocol: 'SASL_PLAINTEXT',
          saslMechanisms: 'PLAIN',
        }),
      })
    );
  });

  it('shows SASL fields when SASL_PLAINTEXT is selected', () => {
    renderConfigEditor({ securityProtocol: 'SASL_PLAINTEXT' });

    expect(screen.getByPlaceholderText('SASL Username')).toBeInTheDocument();
    expect(screen.getByPlaceholderText('SASL Password')).toBeInTheDocument();
  });

  it('shows SASL fields when SASL_SSL is selected', () => {
    renderConfigEditor({ securityProtocol: 'SASL_SSL' });

    expect(screen.getByPlaceholderText('SASL Username')).toBeInTheDocument();
    expect(screen.getByPlaceholderText('SASL Password')).toBeInTheDocument();
  });

  it('hides SASL fields when PLAINTEXT is selected', () => {
    renderConfigEditor({ securityProtocol: 'PLAINTEXT' });

    expect(screen.queryByPlaceholderText('SASL Username')).not.toBeInTheDocument();
    expect(screen.queryByPlaceholderText('SASL Password')).not.toBeInTheDocument();
  });

  it('shows TLS fields when SSL is selected', () => {
    renderConfigEditor({ securityProtocol: 'SSL' });

    expect(screen.getByText('TLS Settings')).toBeInTheDocument();
    expect(screen.getByText('Skip TLS Verification')).toBeInTheDocument();
    expect(screen.getByText('Self-signed Certificate')).toBeInTheDocument();
    expect(screen.getByText('TLS Client Authentication')).toBeInTheDocument();
  });

  it('shows TLS fields when SASL_SSL is selected', () => {
    renderConfigEditor({ securityProtocol: 'SASL_SSL' });

    expect(screen.getByText('TLS Settings')).toBeInTheDocument();
  });

  it('calls onOptionsChange when SASL username changes', () => {
    renderConfigEditor({ securityProtocol: 'SASL_PLAINTEXT' });
    const input = screen.getByPlaceholderText('SASL Username');

    fireEvent.change(input, { target: { value: 'testuser' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          saslUsername: 'testuser',
        }),
      })
    );
  });

  it('calls onOptionsChange when SASL password changes', () => {
    renderConfigEditor({ securityProtocol: 'SASL_PLAINTEXT' });
    const input = screen.getByPlaceholderText('SASL Password');

    fireEvent.change(input, { target: { value: 'testpass' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        secureJsonData: expect.objectContaining({
          saslPassword: 'testpass',
        }),
      })
    );
  });

  it('shows OAuth fields and hides username/password when OAUTHBEARER is selected', () => {
    renderConfigEditor({ securityProtocol: 'SASL_SSL', saslMechanisms: 'OAUTHBEARER' });

    expect(screen.getByPlaceholderText('https://idp.example.com/oauth2/token')).toBeInTheDocument();
    expect(screen.getByPlaceholderText('OAuth Client ID')).toBeInTheDocument();
    expect(screen.getByPlaceholderText('OAuth Client Secret')).toBeInTheDocument();
    expect(screen.getByPlaceholderText('kafka')).toBeInTheDocument();
    expect(screen.queryByPlaceholderText('SASL Username')).not.toBeInTheDocument();
    expect(screen.queryByPlaceholderText('SASL Password')).not.toBeInTheDocument();
  });

  it('hides OAuth fields when a non-OAUTHBEARER mechanism is selected', () => {
    renderConfigEditor({ securityProtocol: 'SASL_SSL', saslMechanisms: 'PLAIN' });

    expect(screen.queryByPlaceholderText('https://idp.example.com/oauth2/token')).not.toBeInTheDocument();
    expect(screen.queryByPlaceholderText('OAuth Client ID')).not.toBeInTheDocument();
    expect(screen.queryByPlaceholderText('OAuth Client Secret')).not.toBeInTheDocument();
  });

  it('calls onOptionsChange when OAuth token endpoint changes', () => {
    renderConfigEditor({ securityProtocol: 'SASL_SSL', saslMechanisms: 'OAUTHBEARER' });
    const input = screen.getByPlaceholderText('https://idp.example.com/oauth2/token');

    fireEvent.change(input, { target: { value: 'https://idp.example.com/token' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          saslOauthTokenEndpoint: 'https://idp.example.com/token',
        }),
      })
    );
  });

  it.each([
    'https://user:secret@idp.example.com/token',
    'https://idp.example.com/token?client_secret=secret',
    'https://idp.example.com/token#secret',
  ])('shows an error for the OAuth token endpoint %s', (saslOauthTokenEndpoint) => {
    renderConfigEditor({ securityProtocol: 'SASL_SSL', saslMechanisms: 'OAUTHBEARER', saslOauthTokenEndpoint });

    expect(
      screen.getByText(/OAuth client credentials go in the Client ID and Client Secret fields/)
    ).toBeInTheDocument();
  });

  it('accepts a plain OAuth token endpoint without an error', () => {
    renderConfigEditor({
      securityProtocol: 'SASL_SSL',
      saslMechanisms: 'OAUTHBEARER',
      saslOauthTokenEndpoint: 'https://login.microsoftonline.com/tenant/oauth2/v2.0/token',
    });

    expect(
      screen.queryByText(/OAuth client credentials go in the Client ID and Client Secret fields/)
    ).not.toBeInTheDocument();
  });

  it('calls onOptionsChange when OAuth client ID changes', () => {
    renderConfigEditor({ securityProtocol: 'SASL_SSL', saslMechanisms: 'OAUTHBEARER' });
    const input = screen.getByPlaceholderText('OAuth Client ID');

    fireEvent.change(input, { target: { value: 'my-client-id' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          saslOauthClientId: 'my-client-id',
        }),
      })
    );
  });

  it('calls onOptionsChange when OAuth scope changes', () => {
    renderConfigEditor({ securityProtocol: 'SASL_SSL', saslMechanisms: 'OAUTHBEARER' });
    const input = screen.getByPlaceholderText('kafka');

    fireEvent.change(input, { target: { value: 'kafka.read' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          saslOauthScope: 'kafka.read',
        }),
      })
    );
  });

  it('calls onOptionsChange when OAuth client secret changes', () => {
    renderConfigEditor({ securityProtocol: 'SASL_SSL', saslMechanisms: 'OAUTHBEARER' });
    const input = screen.getByPlaceholderText('OAuth Client Secret');

    fireEvent.change(input, { target: { value: 'my-secret' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        secureJsonData: expect.objectContaining({
          saslOauthClientSecret: 'my-secret',
        }),
      })
    );
  });

  it('handles OAuth client secret reset', () => {
    renderConfigEditor(
      { securityProtocol: 'SASL_SSL', saslMechanisms: 'OAUTHBEARER' },
      { saslOauthClientSecret: 'existing-secret' },
      { saslOauthClientSecret: true }
    );

    const resetButton = screen.getByTestId('reset-button');
    fireEvent.click(resetButton);

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        secureJsonFields: expect.objectContaining({
          saslOauthClientSecret: false,
        }),
        secureJsonData: expect.objectContaining({
          saslOauthClientSecret: '',
        }),
      })
    );
  });

  it('calls onOptionsChange when TLS skip verify changes', () => {
    renderConfigEditor({ securityProtocol: 'SSL' });
    const checkbox = screen.getAllByTestId('checkbox')[1]; // PDC checkbox is first

    fireEvent.click(checkbox);

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          tlsSkipVerify: true,
        }),
      })
    );
  });

  it('calls onOptionsChange when TLS auth with CA cert changes', () => {
    renderConfigEditor({ securityProtocol: 'SSL' });
    const checkbox = screen.getAllByTestId('checkbox')[2]; // PDC checkbox is first

    fireEvent.click(checkbox);

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          tlsAuthWithCACert: true,
        }),
      })
    );
  });

  it('shows CA certificate textarea when TLS auth with CA cert is enabled', () => {
    renderConfigEditor({ securityProtocol: 'SSL', tlsAuthWithCACert: true });

    expect(screen.getByPlaceholderText('Begins with -----BEGIN CERTIFICATE-----')).toBeInTheDocument();
  });

  it('calls onOptionsChange when TLS client auth changes', () => {
    renderConfigEditor({ securityProtocol: 'SSL' });
    const checkbox = screen.getAllByTestId('checkbox')[3]; // PDC checkbox is first

    fireEvent.click(checkbox);

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          tlsAuth: true,
        }),
      })
    );
  });

  it('shows client certificate fields when TLS client auth is enabled', () => {
    renderConfigEditor({ securityProtocol: 'SSL', tlsAuth: true });

    expect(screen.getByPlaceholderText('domain.example.com')).toBeInTheDocument();
    expect(screen.getAllByPlaceholderText('Begins with -----BEGIN CERTIFICATE-----')).toHaveLength(1);
    expect(screen.getByPlaceholderText('Begins with -----BEGIN PRIVATE KEY-----')).toBeInTheDocument();
  });

  it('calls onOptionsChange when server name changes', () => {
    renderConfigEditor({ securityProtocol: 'SSL', tlsAuth: true });
    const input = screen.getByPlaceholderText('domain.example.com');

    fireEvent.change(input, { target: { value: 'kafka.example.com' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          serverName: 'kafka.example.com',
        }),
      })
    );
  });

  it('calls onOptionsChange when CA certificate changes', () => {
    renderConfigEditor({ securityProtocol: 'SSL', tlsAuthWithCACert: true });
    const textarea = screen.getByPlaceholderText('Begins with -----BEGIN CERTIFICATE-----');

    fireEvent.change(textarea, { target: { value: '-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        secureJsonData: expect.objectContaining({
          tlsCACert: '-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----',
        }),
      })
    );
  });

  it('renders advanced settings section', () => {
    renderConfigEditor();

    expect(screen.getByText('Advanced Settings')).toBeInTheDocument();
    expect(screen.getByPlaceholderText('debug | info | warn | error')).toBeInTheDocument();
  });

  it('calls onOptionsChange when log level changes', () => {
    renderConfigEditor();
    const input = screen.getByPlaceholderText('debug | info | warn | error');

    fireEvent.change(input, { target: { value: 'debug' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          logLevel: 'debug',
        }),
      })
    );
  });

  it('calls onOptionsChange when healthcheck timeout changes', () => {
    renderConfigEditor();
    const input = screen.getByDisplayValue('2000'); // Default healthcheck timeout

    fireEvent.change(input, { target: { value: '5000' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          healthcheckTimeout: 5000,
        }),
      })
    );
  });

  it('validates healthcheck timeout to non-negative values', () => {
    renderConfigEditor();
    const input = screen.getByDisplayValue('2000');

    fireEvent.change(input, { target: { value: '-100' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          healthcheckTimeout: 0,
        }),
      })
    );
  });

  it('calls onOptionsChange when request timeout changes', () => {
    renderConfigEditor();
    const input = screen.getByDisplayValue('0'); // Default request timeout

    fireEvent.change(input, { target: { value: '30000' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          timeout: 30000,
        }),
      })
    );
  });

  it('validates request timeout to non-negative values', () => {
    renderConfigEditor();
    const input = screen.getByDisplayValue('0');

    fireEvent.change(input, { target: { value: '-500' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          timeout: 0,
        }),
      })
    );
  });

  it('handles SASL password reset', () => {
    renderConfigEditor(
      { securityProtocol: 'SASL_PLAINTEXT' },
      { saslPassword: 'existing-password' },
      { saslPassword: true }
    );

    const resetButton = screen.getByTestId('reset-button');
    fireEvent.click(resetButton);

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        secureJsonFields: expect.objectContaining({
          saslPassword: false,
        }),
        secureJsonData: expect.objectContaining({
          saslPassword: '',
        }),
      })
    );
  });

  it('handles TLS CA certificate reset', () => {
    renderConfigEditor(
      { securityProtocol: 'SSL', tlsAuthWithCACert: true },
      { tlsCACert: 'existing-cert' },
      { tlsCACert: true }
    );

    const resetButton = screen.getByTestId('reset-textarea-button');
    fireEvent.click(resetButton);

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        secureJsonFields: expect.objectContaining({
          tlsCACert: false,
        }),
        secureJsonData: expect.objectContaining({
          tlsCACert: '',
        }),
      })
    );
  });

  it('renders schema registry section', () => {
    renderConfigEditor();
    expect(screen.getByText('Schema Registry')).toBeInTheDocument();
    expect(screen.getByPlaceholderText('http://localhost:8081')).toBeInTheDocument();
    expect(screen.getByPlaceholderText('Schema Registry username')).toBeInTheDocument();
    expect(screen.getByPlaceholderText('Schema Registry password')).toBeInTheDocument();
  });

  it('defaults Schema Registry TLS to "Same as Kafka" and hides custom fields', () => {
    renderConfigEditor();
    expect(screen.getByTestId('schema-registry-tls-mode')).toHaveValue('kafka');
    expect(document.getElementById('config-editor-schema-registry-tls-ca-cert')).toBeNull();
  });

  it('switches Schema Registry TLS to custom mode', () => {
    renderConfigEditor();
    fireEvent.change(screen.getByTestId('schema-registry-tls-mode'), { target: { value: 'custom' } });
    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({ schemaRegistryTlsMode: 'custom' }),
      })
    );
  });

  it('shows and updates custom Schema Registry TLS fields', () => {
    renderConfigEditor({ schemaRegistryTlsMode: 'custom' as any });

    fireEvent.change(document.getElementById('config-editor-schema-registry-tls-ca-cert')!, {
      target: { value: 'ca-pem' },
    });
    expect(mockOnOptionsChange).toHaveBeenLastCalledWith(
      expect.objectContaining({
        secureJsonData: expect.objectContaining({ schemaRegistryTlsCACert: 'ca-pem' }),
      })
    );

    fireEvent.change(document.getElementById('config-editor-schema-registry-tls-server-name')!, {
      target: { value: 'sr.internal' },
    });
    expect(mockOnOptionsChange).toHaveBeenLastCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({ schemaRegistryTlsServerName: 'sr.internal' }),
      })
    );

    fireEvent.click(document.getElementById('config-editor-schema-registry-tls-skip-verify')!);
    expect(mockOnOptionsChange).toHaveBeenLastCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({ schemaRegistryTlsSkipVerify: true }),
      })
    );
  });

  it('resets a configured Schema Registry client key', () => {
    renderConfigEditor({ schemaRegistryTlsMode: 'custom' as any }, {}, { schemaRegistryTlsClientKey: true });
    fireEvent.click(screen.getByTestId('reset-textarea-button'));
    expect(mockOnOptionsChange).toHaveBeenLastCalledWith(
      expect.objectContaining({
        secureJsonFields: expect.objectContaining({ schemaRegistryTlsClientKey: false }),
        secureJsonData: expect.objectContaining({ schemaRegistryTlsClientKey: '' }),
      })
    );
  });

  it('calls onOptionsChange when schema registry URL changes', () => {
    renderConfigEditor();
    const input = screen.getByPlaceholderText('http://localhost:8081');

    fireEvent.change(input, { target: { value: 'http://schema-registry:8081' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          schemaRegistryUrl: 'http://schema-registry:8081',
        }),
      })
    );
  });

  it.each(['http://user:secret@registry:8081', 'http://registry:8081?token=secret', 'http://registry:8081#secret'])(
    'shows an error for the schema registry URL %s',
    (schemaRegistryUrl) => {
      renderConfigEditor({ schemaRegistryUrl });

      expect(screen.getByText(/Remove credentials, query parameters and fragments/)).toBeInTheDocument();
    }
  );

  it('accepts comma-separated schema registry URLs without an error', () => {
    renderConfigEditor({ schemaRegistryUrl: 'http://sr1:8081,https://sr2:8081/registry' });

    expect(screen.queryByText(/Remove credentials, query parameters and fragments/)).not.toBeInTheDocument();
  });

  it('calls onOptionsChange when JSON flatten depth changes', () => {
    renderConfigEditor();
    const input = screen.getByDisplayValue('5'); // Default flattenMaxDepth

    fireEvent.change(input, { target: { value: '10' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          flattenMaxDepth: 10,
        }),
      })
    );
  });

  it('calls onOptionsChange when schema registry username changes', () => {
    renderConfigEditor();
    const input = screen.getByPlaceholderText('Schema Registry username');

    fireEvent.change(input, { target: { value: 'registry-user' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          schemaRegistryUsername: 'registry-user',
        }),
      })
    );
  });

  it('validates JSON flatten depth to non-negative values', () => {
    renderConfigEditor();
    const input = screen.getByDisplayValue('5');

    fireEvent.change(input, { target: { value: '-2' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          flattenMaxDepth: 0,
        }),
      })
    );
  });

  it('calls onOptionsChange when schema registry password changes', () => {
    renderConfigEditor();
    const input = screen.getByPlaceholderText('Schema Registry password');

    fireEvent.change(input, { target: { value: 'registry-pass' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        secureJsonData: expect.objectContaining({
          schemaRegistryPassword: 'registry-pass',
        }),
      })
    );
  });

  it('calls onOptionsChange when JSON field limit changes', () => {
    renderConfigEditor();
    const input = screen.getByDisplayValue('1000'); // Default flattenFieldCap

    fireEvent.change(input, { target: { value: '2000' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          flattenFieldCap: 2000,
        }),
      })
    );
  });

  it('handles schema registry password reset', () => {
    renderConfigEditor({}, { schemaRegistryPassword: 'existing-password' }, { schemaRegistryPassword: true });

    const resetButton = screen.getByTestId('reset-button');
    fireEvent.click(resetButton);

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        secureJsonFields: expect.objectContaining({
          schemaRegistryPassword: false,
        }),
        secureJsonData: expect.objectContaining({
          schemaRegistryPassword: '',
        }),
      })
    );
  });

  it('validates JSON field limit to non-negative values', () => {
    renderConfigEditor();
    const input = screen.getByDisplayValue('1000');

    fireEvent.change(input, { target: { value: '-100' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({
          flattenFieldCap: 0,
        }),
      })
    );
  });

  it('preserves existing configuration values', () => {
    const existingConfig = {
      bootstrapServers: 'existing-servers:9092',
      clientId: 'existing-client',
      securityProtocol: 'SASL_SSL',
      saslMechanisms: 'SCRAM-SHA-256',
      saslUsername: 'existing-user',
      logLevel: 'info',
      healthcheckTimeout: 5000,
      timeout: 10000,
      flattenMaxDepth: 8,
      flattenFieldCap: 1500,
      schemaRegistryUrl: 'http://existing-registry:8081',
    };

    renderConfigEditor(existingConfig);

    expect(screen.getByDisplayValue('http://existing-registry:8081')).toBeInTheDocument();
    expect(screen.getByDisplayValue('existing-servers:9092')).toBeInTheDocument();
    expect(screen.getByDisplayValue('existing-client')).toBeInTheDocument();
    expect(screen.getByDisplayValue('existing-user')).toBeInTheDocument();
    expect(screen.getByDisplayValue('info')).toBeInTheDocument();
    expect(screen.getByDisplayValue('5000')).toBeInTheDocument();
    expect(screen.getByDisplayValue('10000')).toBeInTheDocument();
    expect(screen.getByDisplayValue('8')).toBeInTheDocument();
    expect(screen.getByDisplayValue('1500')).toBeInTheDocument();
  });

  it('preserves existing OAUTHBEARER configuration values', () => {
    const existingConfig = {
      securityProtocol: 'SASL_SSL',
      saslMechanisms: 'OAUTHBEARER',
      saslOauthTokenEndpoint: 'https://idp.example.com/token',
      saslOauthClientId: 'existing-client-id',
      saslOauthScope: 'kafka.read',
    };

    renderConfigEditor(existingConfig);

    expect(screen.getByDisplayValue('https://idp.example.com/token')).toBeInTheDocument();
    expect(screen.getByDisplayValue('existing-client-id')).toBeInTheDocument();
    expect(screen.getByDisplayValue('kafka.read')).toBeInTheDocument();
  });

  it('shows GSSAPI fields and hides username/password when GSSAPI is selected', () => {
    renderConfigEditor({ securityProtocol: 'SASL_SSL', saslMechanisms: 'GSSAPI' });

    expect(screen.getByTestId('gssapi-service-name')).toBeInTheDocument();
    expect(screen.getByTestId('gssapi-realm')).toBeInTheDocument();
    expect(screen.getByTestId('gssapi-username')).toBeInTheDocument();
    expect(screen.getByTestId('gssapi-krb5-config')).toBeInTheDocument();
    expect(screen.getByPlaceholderText('Kerberos Password')).toBeInTheDocument();
    expect(screen.queryByPlaceholderText('SASL Username')).not.toBeInTheDocument();
    expect(screen.queryByPlaceholderText('SASL Password')).not.toBeInTheDocument();
    expect(screen.queryByPlaceholderText('https://idp.example.com/oauth2/token')).not.toBeInTheDocument();
  });

  it('hides GSSAPI fields when a non-GSSAPI mechanism is selected', () => {
    renderConfigEditor({ securityProtocol: 'SASL_SSL', saslMechanisms: 'PLAIN' });

    expect(screen.queryByTestId('gssapi-service-name')).not.toBeInTheDocument();
    expect(screen.queryByTestId('gssapi-realm')).not.toBeInTheDocument();
  });

  it('shows the password field and hides the keytab field for password auth (the default)', () => {
    renderConfigEditor({ securityProtocol: 'SASL_SSL', saslMechanisms: 'GSSAPI' });

    expect(screen.getByPlaceholderText('Kerberos Password')).toBeInTheDocument();
    expect(screen.queryByTestId('secret-textarea')).not.toBeInTheDocument();
  });

  it('shows the keytab field and hides password when keytab auth is selected', () => {
    renderConfigEditor({ securityProtocol: 'SASL_SSL', saslMechanisms: 'GSSAPI', saslGssapiAuthType: 'keytab' as any });

    expect(screen.queryByPlaceholderText('Kerberos Password')).not.toBeInTheDocument();
    expect(screen.getByTestId('secret-textarea')).toBeInTheDocument();
  });

  it('calls onOptionsChange when the authentication method changes', () => {
    renderConfigEditor({ securityProtocol: 'SASL_SSL', saslMechanisms: 'GSSAPI' });

    fireEvent.change(screen.getByTestId('gssapi-auth-type'), { target: { value: 'keytab' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({ saslGssapiAuthType: 'keytab' }),
      })
    );
  });

  it('calls onOptionsChange when the GSSAPI realm changes', () => {
    renderConfigEditor({ securityProtocol: 'SASL_SSL', saslMechanisms: 'GSSAPI' });
    fireEvent.change(screen.getByTestId('gssapi-realm'), { target: { value: 'EXAMPLE.COM' } });

    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        jsonData: expect.objectContaining({ saslGssapiRealm: 'EXAMPLE.COM' }),
      })
    );
  });

  it('handles GSSAPI password change and reset', () => {
    renderConfigEditor(
      { securityProtocol: 'SASL_SSL', saslMechanisms: 'GSSAPI' },
      { saslGssapiPassword: 'existing-password' },
      { saslGssapiPassword: true }
    );

    const input = screen.getByPlaceholderText('Kerberos Password');
    fireEvent.change(input, { target: { value: 'new-password' } });
    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        secureJsonData: expect.objectContaining({ saslGssapiPassword: 'new-password' }),
      })
    );

    const resetButton = screen.getByTestId('reset-button');
    fireEvent.click(resetButton);
    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        secureJsonFields: expect.objectContaining({ saslGssapiPassword: false }),
        secureJsonData: expect.objectContaining({ saslGssapiPassword: '' }),
      })
    );
  });

  it('handles GSSAPI keytab change and reset', () => {
    renderConfigEditor(
      { securityProtocol: 'SASL_SSL', saslMechanisms: 'GSSAPI', saslGssapiAuthType: 'keytab' as any },
      { saslGssapiKeytab: 'existing-keytab' },
      { saslGssapiKeytab: true }
    );

    const textarea = screen.getByTestId('secret-textarea');
    fireEvent.change(textarea, { target: { value: 'bmV3LWtleXRhYg==' } });
    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        secureJsonData: expect.objectContaining({ saslGssapiKeytab: 'bmV3LWtleXRhYg==' }),
      })
    );

    const resetButton = screen.getByTestId('reset-textarea-button');
    fireEvent.click(resetButton);
    expect(mockOnOptionsChange).toHaveBeenCalledWith(
      expect.objectContaining({
        secureJsonFields: expect.objectContaining({ saslGssapiKeytab: false }),
        secureJsonData: expect.objectContaining({ saslGssapiKeytab: '' }),
      })
    );
  });

  it('preserves existing GSSAPI configuration values', () => {
    const existingConfig = {
      securityProtocol: 'SASL_SSL',
      saslMechanisms: 'GSSAPI',
      saslGssapiServiceName: 'kafka',
      saslGssapiRealm: 'EXAMPLE.COM',
      saslGssapiUsername: 'grafana',
      saslGssapiKrb5Config: '[libdefaults]\ndefault_realm = EXAMPLE.COM',
    };

    renderConfigEditor(existingConfig);

    expect(screen.getByDisplayValue('EXAMPLE.COM')).toBeInTheDocument();
    expect(screen.getByDisplayValue('grafana')).toBeInTheDocument();
    expect(screen.getByTestId('gssapi-krb5-config')).toHaveValue('[libdefaults]\ndefault_realm = EXAMPLE.COM');
  });

  it('never renders file-path inputs for krb5.conf or the keytab', () => {
    renderConfigEditor({ securityProtocol: 'SASL_SSL', saslMechanisms: 'GSSAPI', saslGssapiAuthType: 'keytab' as any });

    expect(screen.getByTestId('gssapi-krb5-config')).toBeInTheDocument();
    expect(screen.getByTestId('secret-textarea')).toBeInTheDocument();
    expect(screen.queryByTestId('gssapi-krb5-config-source')).not.toBeInTheDocument();
    expect(screen.queryByTestId('gssapi-krb5-config-path')).not.toBeInTheDocument();
    expect(screen.queryByTestId('gssapi-keytab-source')).not.toBeInTheDocument();
    expect(screen.queryByTestId('gssapi-keytab-path')).not.toBeInTheDocument();
  });
});
