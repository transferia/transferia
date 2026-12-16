package common

import (
	"strings"
	"testing"

	"github.com/godror/godror/dsn"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract/model"
	"github.com/transferia/transferia/pkg/providers/oracle"
)

func TestConnectionStringCredentialsRoundTrip(t *testing.T) {
	for _, credentials := range []struct{ user, password string }{
		{"user", "password"},
		{`user" sysdba=true user="other`, `secret" connectString="unchecked_alias`},
		{"user with spaces", "quotes\" backslash\\ newline\n tab\t unicodeпароль"},
	} {
		t.Run(credentials.user, func(t *testing.T) {
			config := oracle.OracleSource{
				ConnectionType:   oracle.OracleTNSConnection,
				TNSConnectString: `(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=db)(PORT=2484))(SECURITY=(SSL_SERVER_CERT_DN="CN=db, O=Example")))`,
				User:             credentials.user,
				Password:         model.SecretString(credentials.password),
			}
			encoded, err := GetConnectionString(&config)
			require.NoError(t, err)
			parsed, err := dsn.Parse(encoded)
			require.NoError(t, err)
			require.Equal(t, credentials.user, parsed.Username)
			require.Equal(t, credentials.password, parsed.Password.Secret())
			expectedConnectString, err := config.ConnectionString()
			require.NoError(t, err)
			require.Equal(t, expectedConnectString, parsed.ConnectString)
			require.False(t, parsed.IsSysDBA)
			require.False(t, parsed.ExternalAuth)
			require.Equal(t, "UTC", parsed.Timezone.String())
		})
	}
}

func TestConnectionStringDefaultService(t *testing.T) {
	for _, connectionType := range []oracle.OracleConnectionType{oracle.OracleSIDConnection, oracle.OracleServiceNameConnection} {
		t.Run(string(connectionType), func(t *testing.T) {
			config := oracle.OracleSource{
				ConnectionType: connectionType,
				Host:           "db.example",
				SID:            "ignored",
				ServiceName:    "ignored",
				User:           "test-user",
				Password:       model.SecretString("test-password"),
			}
			if connectionType == oracle.OracleSIDConnection {
				config.SID = ""
			} else {
				config.ServiceName = ""
			}
			encoded, err := GetConnectionString(&config)
			require.NoError(t, err)
			parsed, err := dsn.Parse(encoded)
			require.NoError(t, err)
			require.Equal(t, "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=)))", parsed.ConnectString)
			require.Equal(t, config.User, parsed.Username)
			require.Equal(t, string(config.Password), parsed.Password.Secret())
		})
	}
}

func TestConnectionStringRejectsPreviouslyStoredUnsafeEndpoint(t *testing.T) {
	// Bypass model.Validate(), as happens with a configuration saved before the
	// policy existed. No Oracle client or database is needed for this rejection.
	config := oracle.OracleSource{
		ConnectionType:   oracle.OracleTNSConnection,
		TNSConnectString: "(DESCRIPTION=(ADDRESS=(PROTOCOL=BEQ)(PROGRAM=local-program)(ARGS=private-marker)))",
	}
	encoded, err := GetConnectionString(&config)
	require.Error(t, err)
	require.Empty(t, encoded)
	require.NotContains(t, err.Error(), "private-marker")
	require.NotContains(t, err.Error(), "local-program")
}

func TestConnectionStringRejectsOversizedDSNWithoutCredentials(t *testing.T) {
	const descriptorPrefix = "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME="
	const descriptorSuffix = ")))"
	// This descriptor fits the model's 64 KiB limit, but adding the logfmt key
	// makes its encoded line exceed the driver's scanner limit.
	longDescriptor := descriptorPrefix + strings.Repeat("a", 64*1024-len(descriptorPrefix)-len(descriptorSuffix)) + descriptorSuffix
	const userMarker = "fake-user-marker"
	const passwordMarker = "fake-password-marker"
	for _, test := range []struct{ name, connectString, user, password string }{
		{"descriptor at model limit", longDescriptor, userMarker, passwordMarker},
		{"oversized user", "db:1521/sales", strings.Repeat(userMarker, 8192), passwordMarker},
		{"oversized password", "db:1521/sales", userMarker, strings.Repeat(passwordMarker, 8192)},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := oracle.OracleSource{
				ConnectionType:   oracle.OracleTNSConnection,
				TNSConnectString: test.connectString,
				User:             test.user,
				Password:         model.SecretString(test.password),
			}
			_, err := config.ConnectionString()
			require.NoError(t, err)
			encoded, err := GetConnectionString(&config)
			require.EqualError(t, err, "cannot parse encoded Oracle connection parameters")
			require.Empty(t, encoded)
			require.NotContains(t, err.Error(), userMarker)
			require.NotContains(t, err.Error(), passwordMarker)
		})
	}
}
