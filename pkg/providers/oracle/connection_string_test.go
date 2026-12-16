package oracle

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNetworkConnectionString(t *testing.T) {
	for _, test := range []struct {
		name, input, expected string
	}{
		{
			name:     "TCP service",
			input:    "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=sales)))",
			expected: "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=sales)))",
		},
		{
			name:     "case whitespace and SID",
			input:    "\n (description =\n (address=(protocol=tcp) (host = db.example) (port=1521))\n (connect_data=(sid=ORCL)))\t",
			expected: "(DESCRIPTION=(ADDRESS=(PROTOCOL=tcp)(HOST=db.example)(PORT=1521))(CONNECT_DATA=(SID=ORCL)))",
		},
		{
			name:     "named inline description",
			input:    "\n SALES_TEST = (description = (enable = broken)(load_balance = on)(failover = on)(transport_connect_timeout = 2)(retry_count = 2) (address = (protocol = tcp)(host = db1.example)(port = 1521)) (address = (protocol = tcp)(host = db2.example)(port = 1521)) (connect_data = (service_name = sales_test)(server = dedicated)) )\t",
			expected: "(DESCRIPTION=(ENABLE=broken)(LOAD_BALANCE=on)(FAILOVER=on)(TRANSPORT_CONNECT_TIMEOUT=2)(RETRY_COUNT=2)(ADDRESS=(PROTOCOL=tcp)(HOST=db1.example)(PORT=1521))(ADDRESS=(PROTOCOL=tcp)(HOST=db2.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=sales_test)(SERVER=dedicated)))",
		},
		{
			name:     "named inline description list",
			input:    "sales.example-1_$#\t=\n (description_list = (description = (address = (protocol = tcp)(host = db1))) (description = (address = (protocol = tcps)(host = db2))))",
			expected: "(DESCRIPTION_LIST=(DESCRIPTION=(ADDRESS=(PROTOCOL=tcp)(HOST=db1)))(DESCRIPTION=(ADDRESS=(PROTOCOL=tcps)(HOST=db2))))",
		},
		{
			name:     "TNS failover with timeout unit",
			input:    "(DESCRIPTION= (ENABLE=broken) (LOAD_BALANCE=off) (FAILOVER=on) (TRANSPORT_CONNECT_TIMEOUT=2s)(RETRY_COUNT=2) (ADDRESS=(PROTOCOL=TCP)(HOST=db1.example)(PORT=1691)) (ADDRESS=(PROTOCOL=TCP)(HOST=db2.example)(PORT=1691)) (CONNECT_DATA=(SERVICE_NAME=sales_test)(SERVER=dedicated)) )",
			expected: "(DESCRIPTION=(ENABLE=broken)(LOAD_BALANCE=off)(FAILOVER=on)(TRANSPORT_CONNECT_TIMEOUT=2s)(RETRY_COUNT=2)(ADDRESS=(PROTOCOL=TCP)(HOST=db1.example)(PORT=1691))(ADDRESS=(PROTOCOL=TCP)(HOST=db2.example)(PORT=1691))(CONNECT_DATA=(SERVICE_NAME=sales_test)(SERVER=dedicated)))",
		},
		{
			name:     "TNS description list with spaced timeout units",
			input:    "(DESCRIPTION_LIST= (DESCRIPTION= (ENABLE=broken) (LOAD_BALANCE=off) (FAILOVER=on) (CONNECT_TIMEOUT=700 ms)(RETRY_COUNT=1) (TRANSPORT_CONNECT_TIMEOUT=500 ms) (ADDRESS=(PROTOCOL=TCP)(host=db1.example)(PORT=1691)) (ADDRESS=(PROTOCOL=TCP)(host=db2.example)(PORT=1691)) (CONNECT_DATA=(SERVICE_NAME=sales)(SERVER=dedicated)) ) )",
			expected: `(DESCRIPTION_LIST=(DESCRIPTION=(ENABLE=broken)(LOAD_BALANCE=off)(FAILOVER=on)(CONNECT_TIMEOUT="700 ms")(RETRY_COUNT=1)(TRANSPORT_CONNECT_TIMEOUT="500 ms")(ADDRESS=(PROTOCOL=TCP)(HOST=db1.example)(PORT=1691))(ADDRESS=(PROTOCOL=TCP)(HOST=db2.example)(PORT=1691))(CONNECT_DATA=(SERVICE_NAME=sales)(SERVER=dedicated))))`,
		},
		{
			name: "TNS description and address lists with TAF",
			input: `(DESCRIPTION_LIST= (LOAD_BALANCE=off)
				(DESCRIPTION= (TRANSPORT_CONNECT_TIMEOUT=20)(RETRY_COUNT=5) (enable=broken)
					(ADDRESS_LIST= (LOAD_BALANCE=on) (ADDRESS=(PROTOCOL=tcp)(HOST=db1.example)(PORT=1681)) (ADDRESS=(PROTOCOL=tcp)(HOST=db2.example)(PORT=1681)))
					(CONNECT_DATA= (SERVICE_NAME=sales_st) (FAILOVER_MODE=(TYPE=SELECT)(METHOD=BASIC)(retries=3)(delay=5))))
				(DESCRIPTION= (TRANSPORT_CONNECT_TIMEOUT=20)(RETRY_COUNT=5) (enable=broken)
					(ADDRESS_LIST= (LOAD_BALANCE=on) (ADDRESS=(PROTOCOL=tcp)(HOST=db1.example)(PORT=1681)) (ADDRESS=(PROTOCOL=tcp)(HOST=db2.example)(PORT=1681)))
					(CONNECT_DATA= (SERVICE_NAME=sales) (FAILOVER_MODE=(TYPE=SELECT)(METHOD=BASIC)(retries=3)(delay=5)))))`,
			expected: "(DESCRIPTION_LIST=(LOAD_BALANCE=off)(DESCRIPTION=(TRANSPORT_CONNECT_TIMEOUT=20)(RETRY_COUNT=5)(ENABLE=broken)(ADDRESS_LIST=(LOAD_BALANCE=on)(ADDRESS=(PROTOCOL=tcp)(HOST=db1.example)(PORT=1681))(ADDRESS=(PROTOCOL=tcp)(HOST=db2.example)(PORT=1681)))(CONNECT_DATA=(SERVICE_NAME=sales_st)(FAILOVER_MODE=(TYPE=SELECT)(METHOD=BASIC)(RETRIES=3)(DELAY=5))))(DESCRIPTION=(TRANSPORT_CONNECT_TIMEOUT=20)(RETRY_COUNT=5)(ENABLE=broken)(ADDRESS_LIST=(LOAD_BALANCE=on)(ADDRESS=(PROTOCOL=tcp)(HOST=db1.example)(PORT=1681))(ADDRESS=(PROTOCOL=tcp)(HOST=db2.example)(PORT=1681)))(CONNECT_DATA=(SERVICE_NAME=sales)(FAILOVER_MODE=(TYPE=SELECT)(METHOD=BASIC)(RETRIES=3)(DELAY=5)))))",
		},
		{
			name:     "quoted TLS certificate",
			input:    `(DESCRIPTION=(ADDRESS=(PROTOCOL="TCPS")(HOST='db.example')(PORT=2484))(CONNECT_DATA=(SERVICE_NAME=sales))(SECURITY=(SSL_SERVER_DN_MATCH=YES)(SSL_SERVER_CERT_DN="CN=db.example, OU=Sales, O=Example")(SSL_VERSION=1.2)))`,
			expected: `(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=db.example)(PORT=2484))(CONNECT_DATA=(SERVICE_NAME=sales))(SECURITY=(SSL_SERVER_DN_MATCH=YES)(SSL_SERVER_CERT_DN="CN=db.example, OU=Sales, O=Example")(SSL_VERSION=1.2)))`,
		},
		{
			name:     "TLS cipher list",
			input:    "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=db))(SECURITY=(SSL_CIPHER_SUITES=(TLS_RSA_WITH_AES_128_CBC_SHA, TLS_RSA_WITH_AES_256_CBC_SHA))))",
			expected: "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=db))(SECURITY=(SSL_CIPHER_SUITES=(TLS_RSA_WITH_AES_128_CBC_SHA,TLS_RSA_WITH_AES_256_CBC_SHA))))",
		},
		{
			name:     "multiline TLS cipher list",
			input:    "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=db))(SECURITY=(SSL_CIPHER_SUITES=(\n\tTLS_RSA_WITH_AES_128_CBC_SHA,\r\n\tTLS_RSA_WITH_AES_256_CBC_SHA\r\n))))",
			expected: "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=db))(SECURITY=(SSL_CIPHER_SUITES=(TLS_RSA_WITH_AES_128_CBC_SHA,TLS_RSA_WITH_AES_256_CBC_SHA))))",
		},
		{
			name:     "address list failover",
			input:    "(DESCRIPTION=(CONNECT_TIMEOUT=2)(TRANSPORT_CONNECT_TIMEOUT=1)(RETRY_COUNT=0)(ADDRESS_LIST=(LOAD_BALANCE=OFF)(FAILOVER=ON)(ADDRESS=(PROTOCOL=TCP)(HOST=db1)(PORT=1521))(ADDRESS=(PROTOCOL=TCP)(HOST=db2)(PORT=1522)))(CONNECT_DATA=(SERVICE_NAME=sales)))",
			expected: "(DESCRIPTION=(CONNECT_TIMEOUT=2)(TRANSPORT_CONNECT_TIMEOUT=1)(RETRY_COUNT=0)(ADDRESS_LIST=(LOAD_BALANCE=OFF)(FAILOVER=ON)(ADDRESS=(PROTOCOL=TCP)(HOST=db1)(PORT=1521))(ADDRESS=(PROTOCOL=TCP)(HOST=db2)(PORT=1522)))(CONNECT_DATA=(SERVICE_NAME=sales)))",
		},
		{
			name:     "description list",
			input:    "(DESCRIPTION_LIST=(FAILOVER=ON)(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db1)))(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=db2))))",
			expected: "(DESCRIPTION_LIST=(FAILOVER=ON)(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db1)))(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=db2))))",
		},
		{
			name:     "Easy Connect",
			input:    "db.example:1522/sales",
			expected: "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example)(PORT=1522))(CONNECT_DATA=(SERVICE_NAME=sales)))",
		},
		{
			name:     "Easy Connect explicit default port",
			input:    "//db.example/sales",
			expected: "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=sales)))",
		},
		{
			name:     "Easy Connect SDU",
			input:    "db.example:1521/sales?sdu=16384",
			expected: "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=sales))(SDU=16384))",
		},
		{
			name:     "Easy Connect network options",
			input:    "db.example:1521/sales?enable=broken&recv_buf_size=32768&send_buf_size=65536&source_route=off&sdu=16384",
			expected: "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=sales))(ENABLE=broken)(RECV_BUF_SIZE=32768)(SDU=16384)(SEND_BUF_SIZE=65536)(SOURCE_ROUTE=off))",
		},
		{
			name:     "Easy Connect default service",
			input:    "//db.example/",
			expected: "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=)))",
		},
		{
			name:     "Easy Connect default service with explicit port",
			input:    "db.example:1521/",
			expected: "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=)))",
		},
		{
			name:     "Easy Connect instance without service",
			input:    "db.example//instance1",
			expected: "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=)(INSTANCE_NAME=instance1)))",
		},
		{
			name:     "Easy Connect server and instance without service",
			input:    "tcp://db.example/:dedicated/instance1",
			expected: "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=)(SERVER=dedicated)(INSTANCE_NAME=instance1)))",
		},
		{
			name:     "TNS compression and receive timeout",
			input:    "(DESCRIPTION=(COMPRESSION=on)(COMPRESSION_LEVELS=(LEVEL=low)(LEVEL=high))(RECV_TIMEOUT=10ms)(ADDRESS=(PROTOCOL=TCP)(HOST=db))(CONNECT_DATA=(SERVICE_NAME=sales)))",
			expected: "(DESCRIPTION=(COMPRESSION=on)(COMPRESSION_LEVELS=(LEVEL=low)(LEVEL=high))(RECV_TIMEOUT=10ms)(ADDRESS=(PROTOCOL=TCP)(HOST=db))(CONNECT_DATA=(SERVICE_NAME=sales)))",
		},
		{
			name:     "TNS address buffers and description list routing",
			input:    "(DESCRIPTION_LIST=(SOURCE_ROUTE=on)(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db)(RECV_BUF_SIZE=32768)(SEND_BUF_SIZE=65536))(CONNECT_DATA=(SERVICE_NAME=sales))))",
			expected: "(DESCRIPTION_LIST=(SOURCE_ROUTE=on)(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db)(RECV_BUF_SIZE=32768)(SEND_BUF_SIZE=65536))(CONNECT_DATA=(SERVICE_NAME=sales))))",
		},
		{
			name:     "Easy Connect IPv6 and instance",
			input:    "tcp://[2001:db8::1]:1522/sales:dedicated/instance1",
			expected: "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=2001:db8::1)(PORT=1522))(CONNECT_DATA=(SERVICE_NAME=sales)(SERVER=dedicated)(INSTANCE_NAME=instance1)))",
		},
		{
			name:     "Easy Connect grouped ports and balancing",
			input:    "db1:1521,db2,db3:1522/sales",
			expected: "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db1)(PORT=1521))(ADDRESS=(PROTOCOL=TCP)(HOST=db2)(PORT=1522))(ADDRESS=(PROTOCOL=TCP)(HOST=db3)(PORT=1522))(CONNECT_DATA=(SERVICE_NAME=sales))(LOAD_BALANCE=ON))",
		},
		{
			name:     "Easy Connect explicit balancing overrides default",
			input:    "db1,db2:1522/sales?load_balance=off&connect_timeout=2",
			expected: "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db1)(PORT=1522))(ADDRESS=(PROTOCOL=TCP)(HOST=db2)(PORT=1522))(CONNECT_DATA=(SERVICE_NAME=sales))(CONNECT_TIMEOUT=2)(LOAD_BALANCE=off))",
		},
		{
			name:     "Easy Connect TCPS certificate checking default",
			input:    "tcps://db.example:2484/sales",
			expected: "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=db.example)(PORT=2484))(CONNECT_DATA=(SERVICE_NAME=sales))(SECURITY=(SSL_SERVER_DN_MATCH=ON)))",
		},
		{
			name:     "Easy Connect TCPS explicit security options",
			input:    `tcps://db.example:2484/sales?ssl_server_dn_match=off&ssl_server_cert_dn="CN=db.example, O=Example"`,
			expected: `(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=db.example)(PORT=2484))(CONNECT_DATA=(SERVICE_NAME=sales))(SECURITY=(SSL_SERVER_CERT_DN="CN=db.example, O=Example")(SSL_SERVER_DN_MATCH=off)))`,
		},
		{
			name:     "Easy Connect preserves raw parameter characters",
			input:    `tcps://db:2484/sales?ssl_server_cert_dn="CN=db+OU=100%Example&Co"`,
			expected: `(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=db)(PORT=2484))(CONNECT_DATA=(SERVICE_NAME=sales))(SECURITY=(SSL_SERVER_CERT_DN="CN=db+OU=100%Example&Co")(SSL_SERVER_DN_MATCH=ON)))`,
		},
		{
			name:     "scheme-less Easy Connect with URI in certificate DN",
			input:    `db:2484/sales?ssl_server_cert_dn="CN=db, OU=https://issuer.example/a?b=c"&ssl_server_dn_match=on`,
			expected: `(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db)(PORT=2484))(CONNECT_DATA=(SERVICE_NAME=sales))(SECURITY=(SSL_SERVER_CERT_DN="CN=db, OU=https://issuer.example/a?b=c")(SSL_SERVER_DN_MATCH=on)))`,
		},
		{
			name:     "TCPS Easy Connect with URI in certificate DN",
			input:    `tcps://db:2484/sales?ssl_server_cert_dn="CN=db, OU=https://issuer.example/a?b=c"`,
			expected: `(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=db)(PORT=2484))(CONNECT_DATA=(SERVICE_NAME=sales))(SECURITY=(SSL_SERVER_CERT_DN="CN=db, OU=https://issuer.example/a?b=c")(SSL_SERVER_DN_MATCH=ON)))`,
		},
		{
			name:     "service containing harmless forbidden word",
			input:    "db.example:1521/beq_program",
			expected: "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=beq_program)))",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := OracleSource{ConnectionType: OracleTNSConnection, TNSConnectString: test.input}
			require.NoError(t, config.Validate())
			actual, err := config.ConnectionString()
			require.NoError(t, err)
			require.Equal(t, test.expected, actual)
			config.TNSConnectString = actual
			roundTrip, err := config.ConnectionString()
			require.NoError(t, err)
			require.Equal(t, actual, roundTrip)
		})
	}
}

func TestRejectUnsafeConnectionString(t *testing.T) {
	const network = "(ADDRESS=(PROTOCOL=TCP)(HOST=db)(PORT=1521))"
	const beq = "(ADDRESS=(PROTOCOL=BEQ)(PROGRAM=local-program)(ARGV0=local-program)(ARGS=arguments))"
	for name, input := range map[string]string{
		"BEQ":                                      "(DESCRIPTION=" + beq + ")",
		"mixed case BEQ":                           "(DESCRIPTION=(ADDRESS=(PROTOCOL = bEq)(HOST=db)))",
		"quoted BEQ":                               `(DESCRIPTION=(ADDRESS=(PROTOCOL="BEQ")(HOST=db)))`,
		"second address":                           "(DESCRIPTION=(ADDRESS_LIST=" + network + beq + "))",
		"second description":                       "(DESCRIPTION_LIST=(DESCRIPTION=" + network + ")(DESCRIPTION=" + beq + "))",
		"IPC":                                      "(DESCRIPTION=(ADDRESS=(PROTOCOL=IPC)(HOST=db)))",
		"unknown protocol":                         "(DESCRIPTION=(ADDRESS=(PROTOCOL=OTHER)(HOST=db)))",
		"missing protocol":                         "(DESCRIPTION=(ADDRESS=(HOST=db)))",
		"missing host":                             "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)))",
		"missing address":                          "(DESCRIPTION=(CONNECT_DATA=(SERVICE_NAME=db)))",
		"missing description":                      "(DESCRIPTION_LIST=(FAILOVER=ON))",
		"duplicate protocol":                       "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(PROTOCOL=BEQ)(HOST=db)))",
		"duplicate host":                           "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db)(HOST=other)))",
		"program under TCP":                        "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db)(PROGRAM=local-program)))",
		"program under connect data":               "(DESCRIPTION=" + network + "(CONNECT_DATA=(PROGRAM=local-program)))",
		"argv0":                                    "(DESCRIPTION=" + network + "(ARGV0=local-program))",
		"args":                                     "(DESCRIPTION=" + network + "(ARGS=arguments))",
		"envs":                                     "(DESCRIPTION=" + network + "(ENVS=environment))",
		"listener command":                         "(DESCRIPTION=" + network + "(CONNECT_DATA=(COMMAND=spawn)))",
		"external auth provider":                   "(DESCRIPTION=" + network + "(SECURITY=(AUTHENTICATION_SERVICE=provider)))",
		"token provider":                           "(DESCRIPTION=" + network + "(SECURITY=(TOKEN_AUTH=OCI_TOKEN)))",
		"cipher list injection":                    "(DESCRIPTION=" + network + "(SECURITY=(SSL_CIPHER_SUITES=(PROGRAM=local-program))))",
		"backup alias":                             "(DESCRIPTION=" + network + "(CONNECT_DATA=(FAILOVER_MODE=(BACKUP=unchecked_alias))))",
		"opaque alias":                             "ORCL",
		"ambiguous bare host":                      "db.example",
		"LDAP naming":                              "ldap://directory/db",
		"named opaque alias":                       "SALES=ORCL",
		"named LDAP reference":                     "SALES=ldap://directory/db",
		"named network address":                    "SALES=db:1521/sales",
		"empty inline name":                        "=(DESCRIPTION=" + network + ")",
		"inline name with whitespace":              "SALES TEST=(DESCRIPTION=" + network + ")",
		"inline name with Unicode":                 "SALES_тест=(DESCRIPTION=" + network + ")",
		"inline name with slash":                   "SALES/TEST=(DESCRIPTION=" + network + ")",
		"inline name with NUL":                     "SALES\x00=(DESCRIPTION=" + network + ")",
		"quoted inline name":                       "\"SALES\"=(DESCRIPTION=" + network + ")",
		"multiple inline names":                    "SALES,TEST=(DESCRIPTION=" + network + ")",
		"multiple inline definitions":              "SALES=(DESCRIPTION=" + network + ") TEST=(DESCRIPTION=" + network + ")",
		"repeated inline assignment":               "SALES=TEST=(DESCRIPTION=" + network + ")",
		"inline BEQ":                               "SALES=(DESCRIPTION=" + beq + ")",
		"inline IPC":                               "SALES=(DESCRIPTION=(ADDRESS=(PROTOCOL=IPC)(HOST=db)))",
		"inline program under TCP":                 "SALES=(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db)(PROGRAM=local-program)))",
		"inline second local address":              "SALES=(DESCRIPTION=(ADDRESS_LIST=" + network + beq + "))",
		"inline invalid root":                      "SALES=" + network,
		"inline trailing descriptor":               "SALES=(DESCRIPTION=" + network + ")(DESCRIPTION=" + network + ")",
		"inline trailing text":                     "SALES=(DESCRIPTION=" + network + ") trailing",
		"inline unclosed":                          "SALES=(DESCRIPTION=" + network,
		"inline oversized original":                strings.Repeat("a", maxConnectStringLength) + "=(DESCRIPTION=" + network + ")",
		"implicit local":                           "",
		"whitespace only":                          " \n\t ",
		"trailing descriptor":                      "(DESCRIPTION=" + network + ")" + beq,
		"trailing text":                            "(DESCRIPTION=" + network + ") trailing",
		"unclosed":                                 "(DESCRIPTION=" + network,
		"quoted terminator":                        `(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST="db)")))`,
		"unclosed quote":                           `(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST="db)))`,
		"backslash escape":                         `(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db\)))`,
		"NUL":                                      "(DESCRIPTION=" + network + ")\x00",
		"embedded NUL":                             "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP\x00BEQ)(HOST=db)))",
		"invalid UTF8":                             "(DESCRIPTION=" + network + ")\xff",
		"split protocol token":                     "(DESCRIPTION=(ADDRESS=(PROTOCOL=T\nCP)(HOST=db)))",
		"invalid IPv6 brackets":                    "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=[::1)))",
		"too deep":                                 strings.Repeat("(DESCRIPTION=", maxConnectStringDepth+1) + network + strings.Repeat(")", maxConnectStringDepth+1),
		"too large":                                "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=" + strings.Repeat("a", maxConnectStringLength) + ")))",
		"Easy Connect bad port":                    "db:65536/sales",
		"Easy Connect userinfo":                    "user@db:1521/sales",
		"Easy Connect local protocol":              "beq://db/sales",
		"Easy Connect program option":              "db:1521/sales?program=local-program",
		"Easy Connect nested query":                "db:1521/sales?connect_timeout=(PROGRAM=x)",
		"Easy Connect duplicate option":            "db:1521/sales?retry_count=1&retry_count=2",
		"Easy Connect case duplicate":              "db:1521/sales?retry_count=1&RETRY_COUNT=2",
		"Easy Connect duplicate TLS option":        "tcps://db:2484/sales?ssl_server_dn_match=on&SSL_SERVER_DN_MATCH=off",
		"Easy Connect SDU injection":               "db:1521/sales?sdu=16384)(PROGRAM=local-program)",
		"Easy Connect network option injection":    `db:1521/sales?enable="broken)(PROGRAM=local-program)"`,
		"Easy Connect network option with BEQ":     "beq://db/sales?sdu=16384",
		"Easy Connect network option with program": "db:1521/sales?sdu=16384&program=local-program",
		"Easy Connect network option with wallet":  "db:1521/sales?sdu=16384&wallet_location=/tmp/wallet",
		"network option before BEQ address":        "(DESCRIPTION=(SDU=16384)(ADDRESS_LIST=" + network + beq + "))",
		"nested receive timeout":                   "(DESCRIPTION=" + network + "(RECV_TIMEOUT=(PROGRAM=local-program)))",
		"nested address buffer":                    "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db)(RECV_BUF_SIZE=(PROGRAM=local-program))))",
		"compression program":                      "(DESCRIPTION=" + network + "(COMPRESSION_LEVELS=(PROGRAM=local-program)))",
		"compression BEQ":                          "(DESCRIPTION=" + network + "(COMPRESSION_LEVELS=" + beq + "))",
		"nested compression level":                 "(DESCRIPTION=" + network + "(COMPRESSION_LEVELS=(LEVEL=(PROGRAM=local-program))))",
		"unknown compression level":                "(DESCRIPTION=" + network + "(COMPRESSION_LEVELS=(LEVEL=other)))",
		"compression level outside list":           "(DESCRIPTION=" + network + "(LEVEL=low))",
		"duplicate compression lists":              "(DESCRIPTION=" + network + "(COMPRESSION_LEVELS=(LEVEL=low))(COMPRESSION_LEVELS=(LEVEL=high)))",
		"default service with unsafe protocol":     "beq://db/",
		"default service with injected instance":   "db:1521//instance)(PROGRAM=local-program)",
		"split TLS cipher name":                    "(DESCRIPTION=" + network + "(SECURITY=(SSL_CIPHER_SUITES=(TLS_RSA_WITH_\nAES_128_CBC_SHA))))",
		"TLS cipher control character":             "(DESCRIPTION=" + network + "(SECURITY=(SSL_CIPHER_SUITES=(\x00TLS_RSA_WITH_AES_128_CBC_SHA))))",
		"TLS cipher vertical tab":                  "(DESCRIPTION=" + network + "(SECURITY=(SSL_CIPHER_SUITES=(\vTLS_RSA_WITH_AES_128_CBC_SHA))))",
		"empty multiline TLS cipher":               "(DESCRIPTION=" + network + "(SECURITY=(SSL_CIPHER_SUITES=(TLS_RSA_WITH_AES_128_CBC_SHA,\n\t))))",
		"multiline cipher list injection":          "(DESCRIPTION=" + network + "(SECURITY=(SSL_CIPHER_SUITES=(\nPROGRAM=local-program\n))))",
		"URI in DN does not allow BEQ":             `beq://db/sales?ssl_server_cert_dn="CN=db, OU=https://issuer.example"`,
		"URI in DN does not allow alias":           `ORCL?ssl_server_cert_dn="CN=db, OU=https://issuer.example"`,
		"URI in DN with injected descriptor":       `db:1521/sales?ssl_server_cert_dn="CN=https://issuer.example)(PROGRAM=local-program)"`,
	} {
		t.Run(name, func(t *testing.T) {
			config := OracleSource{ConnectionType: OracleTNSConnection, TNSConnectString: input}
			require.Error(t, config.Validate())
			actual, err := config.ConnectionString()
			require.Error(t, err)
			require.Empty(t, actual)
		})
	}
}

func TestInstanceConnectionString(t *testing.T) {
	for _, connectionType := range []OracleConnectionType{OracleSIDConnection, OracleServiceNameConnection} {
		t.Run(string(connectionType), func(t *testing.T) {
			config := OracleSource{ConnectionType: connectionType, Host: "db.example", Port: 1522, SID: "ORCL", ServiceName: "ORCL"}
			actual, err := config.ConnectionString()
			require.NoError(t, err)
			require.Equal(t, "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example)(PORT=1522))(CONNECT_DATA=(SERVICE_NAME=ORCL)))", actual)
			config.Host, config.Port = "[::1]", 0
			actual, err = config.ConnectionString()
			require.NoError(t, err)
			require.Contains(t, actual, "(HOST=::1)(PORT=1521)")
			config.Host = "db)(PROTOCOL=BEQ"
			require.Error(t, config.Validate())
			config.Host, config.Port = "db", -1
			require.Error(t, config.Validate())
			config.Port, config.SID, config.ServiceName = 1521, "ORCL?program=x", "ORCL?program=x"
			require.Error(t, config.Validate())
		})
	}
}

func TestInstanceDefaultServiceConnectionString(t *testing.T) {
	for _, connectionType := range []OracleConnectionType{OracleSIDConnection, OracleServiceNameConnection} {
		t.Run(string(connectionType), func(t *testing.T) {
			for _, test := range []struct {
				name, other, expected string
				port                  int
			}{
				{"explicit port", "", "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example)(PORT=1522))(CONNECT_DATA=(SERVICE_NAME=)))", 1522},
				{"default port", "", "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=)))", 0},
				{"other field is ignored", "ignored", "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.example)(PORT=1522))(CONNECT_DATA=(SERVICE_NAME=)))", 1522},
			} {
				t.Run(test.name, func(t *testing.T) {
					config := OracleSource{ConnectionType: connectionType, Host: "db.example", Port: test.port}
					if connectionType == OracleSIDConnection {
						config.ServiceName = test.other
					} else {
						config.SID = test.other
					}
					require.NoError(t, config.Validate())
					actual, err := config.ConnectionString()
					require.NoError(t, err)
					require.Equal(t, test.expected, actual)
				})
			}
			for _, config := range []OracleSource{
				{Host: "", Port: 1521},
				{Host: "db)(PROTOCOL=BEQ", Port: 1521},
				{Host: "db", Port: -1},
				{Host: "db", Port: 65536},
				{Host: "db", Port: 1521, SID: " ", ServiceName: " "},
				{Host: "db", Port: 1521, SID: "\t", ServiceName: "\t"},
				{Host: "db", Port: 1521, SID: "x?program=y", ServiceName: "x?program=y"},
			} {
				config.ConnectionType = connectionType
				require.Error(t, config.Validate())
				actual, err := config.ConnectionString()
				require.Error(t, err)
				require.Empty(t, actual)
			}
		})
	}
}

func TestEasyConnectOptionErrors(t *testing.T) {
	const marker = "fake-private-value"
	for _, test := range []struct{ name, query, expected string }{
		{"duplicate", "retry_count=" + marker + "&RETRY_COUNT=1", "duplicate Oracle Easy Connect parameter: specify each parameter only once"},
		{"invalid key", marker + "-key=1", "invalid Oracle Easy Connect parameter: use name=value pairs separated by '&'"},
		{"missing equals", marker, "invalid Oracle Easy Connect parameter: use name=value pairs separated by '&'"},
		{"unterminated quote", `ssl_server_cert_dn="` + marker, "unterminated Oracle Easy Connect parameter: close the value with a double quote"},
		{"data after quote", `ssl_server_cert_dn="CN=db"` + marker, "invalid data after Oracle Easy Connect parameter: separate parameters with '&' after the closing quote"},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := OracleSource{ConnectionType: OracleTNSConnection, TNSConnectString: "db:1521/sales?" + test.query}
			actual, err := config.ConnectionString()
			require.ErrorContains(t, err, test.expected)
			require.NotContains(t, err.Error(), marker)
			require.Empty(t, actual)
		})
	}
}

func FuzzConnectionString(f *testing.F) {
	f.Add("db:1521/sales")
	f.Add("tcps://db:2484/sales?ssl_server_dn_match=on")
	f.Add("(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db)))")
	f.Add("(DESCRIPTION=(ADDRESS=(PROTOCOL=BEQ)(PROGRAM=local-program)))")
	f.Fuzz(func(t *testing.T, input string) {
		config := OracleSource{ConnectionType: OracleTNSConnection, TNSConnectString: input}
		actual, err := config.ConnectionString()
		if err != nil {
			return
		}
		// Successful output is an explicit descriptor, never a naming alias, and
		// the exact bytes handed to OCI must pass the same policy unchanged.
		require.True(t, strings.HasPrefix(actual, "(DESCRIPTION"))
		config.TNSConnectString = actual
		roundTrip, err := config.ConnectionString()
		require.NoError(t, err)
		require.Equal(t, actual, roundTrip)
	})
}
