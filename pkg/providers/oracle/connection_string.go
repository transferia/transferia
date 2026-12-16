package oracle

import (
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	maxConnectStringLength = 64 * 1024
	maxConnectStringDepth  = 16
)

// ConnectionString returns a fully specified network connect descriptor. Never
// pass an unvalidated alias or descriptor to OCI: local transports can start
// programs, and naming methods can resolve aliases to such transports.
func (oracle *OracleSource) ConnectionString() (string, error) {
	descriptor, err := oracle.connectionDescriptor()
	if err != nil {
		return "", err
	}
	if err := descriptor.validate(); err != nil {
		return "", fmt.Errorf("invalid Oracle network connection: %w", err)
	}
	var out strings.Builder
	descriptor.write(&out)
	if out.Len() > maxConnectStringLength {
		return "", fmt.Errorf("Oracle connect descriptor exceeds %d bytes", maxConnectStringLength)
	}
	return out.String(), nil
}

func (oracle *OracleSource) connectionDescriptor() (connectNode, error) {
	switch oracle.ConnectionType {
	case OracleTNSConnection, "":
		return parseConnectString(oracle.TNSConnectString)
	case OracleSIDConnection, OracleServiceNameConnection:
		port := oracle.Port
		if port == 0 {
			port = 1521
		}
		service := oracle.ServiceName
		if oracle.ConnectionType == OracleSIDConnection {
			// Historically SID used host:port/SID (Easy Connect), which selects
			// SERVICE_NAME. Preserve that behavior rather than emitting a SID key.
			service = oracle.SID
		}
		if service != "" && !validServiceName(service) {
			return connectNode{}, fmt.Errorf("Oracle service name must be an identifier or empty")
		}
		return connectNode{key: "DESCRIPTION", value: "", children: []connectNode{
			networkAddress("TCP", oracle.Host, strconv.Itoa(port)),
			{key: "CONNECT_DATA", value: "", children: []connectNode{{key: "SERVICE_NAME", value: service, children: nil}}},
		}}, nil
	default:
		return connectNode{}, fmt.Errorf("unsupported Oracle connection type")
	}
}

func parseConnectString(input string) (connectNode, error) {
	if len(input) > maxConnectStringLength || !utf8.ValidString(input) {
		return connectNode{}, fmt.Errorf("Oracle connection must be valid UTF-8 of at most %d bytes", maxConnectStringLength)
	}
	input = strings.TrimSpace(input)
	if len(input) == 0 {
		return connectNode{}, fmt.Errorf("Oracle connection must be a non-empty network address or descriptor of at most %d bytes", maxConnectStringLength)
	}

	// A single inline NAME = (...) definition contains its own descriptor;
	// discard only the validated name, without invoking external resolution.
	name, value, hasAssignment := strings.Cut(input, "=")
	name = strings.TrimSpace(name)
	value = strings.TrimSpace(value)
	if hasAssignment && validServiceName(name) && strings.HasPrefix(value, "(") {
		input = value
	}

	var descriptor connectNode
	var err error
	if strings.HasPrefix(input, "(") {
		parser := connectParser{input: input, pos: 0}
		descriptor, err = parser.node(0)
		parser.space()
		if err == nil && parser.pos != len(input) {
			err = fmt.Errorf("unexpected data after Oracle connect descriptor")
		}
	} else {
		descriptor, err = parseNetworkAddress(input)
	}
	if err != nil {
		return connectNode{}, fmt.Errorf("cannot parse Oracle connection: %w", err)
	}
	return descriptor, nil
}

type connectNode struct {
	key      string
	value    string
	children []connectNode
}

// The allowlist deliberately describes network connection settings, not the
// complete Oracle Net language (which also includes local process execution).
var connectChildren = map[string]string{
	"":                   " DESCRIPTION DESCRIPTION_LIST ",
	"DESCRIPTION_LIST":   " DESCRIPTION LOAD_BALANCE FAILOVER SOURCE_ROUTE ",
	"DESCRIPTION":        " ADDRESS ADDRESS_LIST CONNECT_DATA SECURITY CONNECT_TIMEOUT TRANSPORT_CONNECT_TIMEOUT RECV_TIMEOUT RETRY_COUNT RETRY_DELAY EXPIRE_TIME SDU RECV_BUF_SIZE SEND_BUF_SIZE ENABLE LOAD_BALANCE FAILOVER SOURCE_ROUTE COMPRESSION COMPRESSION_LEVELS ",
	"ADDRESS_LIST":       " ADDRESS LOAD_BALANCE FAILOVER SOURCE_ROUTE ",
	"ADDRESS":            " PROTOCOL HOST PORT HTTPS_PROXY HTTPS_PROXY_PORT RECV_BUF_SIZE SEND_BUF_SIZE ",
	"CONNECT_DATA":       " SERVICE_NAME SID INSTANCE_NAME SERVER GLOBAL_NAME UR FAILOVER_MODE ",
	"FAILOVER_MODE":      " TYPE METHOD RETRIES DELAY ",
	"SECURITY":           " SSL_SERVER_DN_MATCH SSL_SERVER_CERT_DN SSL_VERSION SSL_CIPHER_SUITES ",
	"COMPRESSION_LEVELS": " LEVEL ",
}

func (node connectNode) validate() error {
	// The root has no parent; its allowed keys are DESCRIPTION and DESCRIPTION_LIST.
	return node.validateUnder("")
}

func (node connectNode) validateUnder(parent string) error {
	if !strings.Contains(connectChildren[parent], " "+node.key+" ") {
		return fmt.Errorf("unsupported Oracle connection parameter %s", node.key)
	}
	if _, container := connectChildren[node.key]; !container {
		// An empty service name selects the listener's default service.
		if len(node.children) != 0 || node.value == "" && node.key != "SERVICE_NAME" {
			return fmt.Errorf("Oracle connection parameter %s requires a value", node.key)
		}
		if node.key == "SSL_CIPHER_SUITES" {
			for _, suite := range strings.Split(node.value, ",") {
				if !validCipherName(strings.Trim(suite, " \r\n\t")) {
					return fmt.Errorf("invalid Oracle TLS cipher list")
				}
			}
			return nil
		}
		if err := validConnectValue(node.value); err != nil {
			return fmt.Errorf("invalid Oracle parameter value: %w", err)
		}
		switch node.key {
		case "LEVEL":
			if !strings.EqualFold(node.value, "low") && !strings.EqualFold(node.value, "high") {
				return fmt.Errorf("unsupported Oracle compression level")
			}
		case "PROTOCOL":
			if !strings.EqualFold(node.value, "TCP") && !strings.EqualFold(node.value, "TCPS") {
				return fmt.Errorf("Oracle connections support only TCP and TCPS protocols")
			}
		case "HOST", "HTTPS_PROXY":
			if !validNetworkHost(node.value) {
				return fmt.Errorf("invalid Oracle network host")
			}
		case "PORT", "HTTPS_PROXY_PORT":
			port, err := strconv.Atoi(node.value)
			if err != nil || port < 1 || port > 65535 {
				return fmt.Errorf("Oracle port must be between 1 and 65535")
			}
		}
		return nil
	}
	if node.value != "" || len(node.children) == 0 {
		return fmt.Errorf("Oracle connection parameter %s requires nested parameters", node.key)
	}
	seen := make(map[string]bool)
	for _, child := range node.children {
		if seen[child.key] && child.key != "ADDRESS" && child.key != "ADDRESS_LIST" && child.key != "DESCRIPTION" && !(node.key == "COMPRESSION_LEVELS" && child.key == "LEVEL") {
			return fmt.Errorf("duplicate Oracle connection parameter %s", child.key)
		}
		seen[child.key] = true
		if err := child.validateUnder(node.key); err != nil {
			return fmt.Errorf("invalid nested Oracle parameter: %w", err)
		}
	}
	switch node.key {
	case "DESCRIPTION":
		if !seen["ADDRESS"] && !seen["ADDRESS_LIST"] {
			return fmt.Errorf("Oracle connect descriptor requires a network address")
		}
	case "ADDRESS_LIST":
		if !seen["ADDRESS"] {
			return fmt.Errorf("Oracle address list requires a network address")
		}
	case "DESCRIPTION_LIST":
		if !seen["DESCRIPTION"] {
			return fmt.Errorf("Oracle description list requires a connect descriptor")
		}
	case "ADDRESS":
		if !seen["PROTOCOL"] || !seen["HOST"] {
			return fmt.Errorf("Oracle address requires explicit TCP/TCPS protocol and host")
		}
	}
	return nil
}

func validConnectValue(value string) error {
	if !utf8.ValidString(value) || len(value) > maxConnectStringLength {
		return fmt.Errorf("invalid Oracle connection value")
	}
	for _, char := range value {
		if char < 32 || char == 127 || strings.ContainsRune("()\\\"'", char) {
			return fmt.Errorf("unsupported character in Oracle connection value")
		}
	}
	return nil
}

func validCipherName(name string) bool {
	if name == "" {
		return false
	}
	for _, char := range name {
		if !(char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || char == '_') {
			return false
		}
	}
	return true
}

func validNetworkHost(host string) bool {
	if strings.HasPrefix(host, "[") || strings.HasSuffix(host, "]") {
		return strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") && net.ParseIP(host[1:len(host)-1]) != nil
	}
	if net.ParseIP(host) != nil {
		return true
	}
	if host == "" {
		return false
	}
	for _, char := range host {
		if !(char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || strings.ContainsRune(".-_", char)) {
			return false
		}
	}
	return true
}

func validServiceName(name string) bool {
	if name == "" {
		return false
	}
	for _, char := range name {
		if !(char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || strings.ContainsRune("._$#-", char)) {
			return false
		}
	}
	return true
}

func (node connectNode) write(out *strings.Builder) {
	out.WriteByte('(')
	out.WriteString(node.key)
	out.WriteByte('=')
	if len(node.children) != 0 {
		for _, child := range node.children {
			child.write(out)
		}
	} else if node.key == "SSL_CIPHER_SUITES" {
		out.WriteByte('(')
		for index, suite := range strings.Split(node.value, ",") {
			if index != 0 {
				out.WriteByte(',')
			}
			out.WriteString(strings.TrimSpace(suite))
		}
		out.WriteByte(')')
	} else if strings.ContainsAny(node.value, " =,#;") {
		out.WriteByte('"')
		out.WriteString(node.value)
		out.WriteByte('"')
	} else {
		out.WriteString(node.value)
	}
	out.WriteByte(')')
}

type connectParser struct {
	input string
	pos   int
}

func (parser *connectParser) space() {
	for parser.pos < len(parser.input) && strings.ContainsRune(" \r\n\t", rune(parser.input[parser.pos])) {
		parser.pos++
	}
}

func (parser *connectParser) consume(char byte) bool {
	parser.space()
	if parser.pos < len(parser.input) && parser.input[parser.pos] == char {
		parser.pos++
		return true
	}
	return false
}

func (parser *connectParser) node(depth int) (connectNode, error) {
	var node connectNode
	if depth >= maxConnectStringDepth || !parser.consume('(') {
		return node, fmt.Errorf("invalid or excessively nested Oracle connect descriptor")
	}
	parser.space()
	start := parser.pos
	for parser.pos < len(parser.input) {
		char := parser.input[parser.pos]
		if !(char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || char == '_') {
			break
		}
		parser.pos++
	}
	node.key = strings.ToUpper(parser.input[start:parser.pos])
	if node.key == "" || len(node.key) > 64 || !parser.consume('=') {
		return node, fmt.Errorf("invalid Oracle connection parameter")
	}
	parser.space()
	if node.key == "SSL_CIPHER_SUITES" && parser.consume('(') {
		start = parser.pos
		for parser.pos < len(parser.input) && parser.input[parser.pos] != ')' {
			parser.pos++
		}
		node.value = parser.input[start:parser.pos]
		if !parser.consume(')') {
			return node, fmt.Errorf("unbalanced Oracle TLS cipher list")
		}
	} else if parser.pos < len(parser.input) && parser.input[parser.pos] == '(' {
		for parser.pos < len(parser.input) && parser.input[parser.pos] == '(' {
			child, err := parser.node(depth + 1)
			if err != nil {
				return node, fmt.Errorf("cannot parse nested Oracle parameter: %w", err)
			}
			node.children = append(node.children, child)
			parser.space()
		}
	} else if parser.pos < len(parser.input) && (parser.input[parser.pos] == '"' || parser.input[parser.pos] == '\'') {
		quote := parser.input[parser.pos]
		parser.pos++
		start = parser.pos
		for parser.pos < len(parser.input) && parser.input[parser.pos] != quote {
			parser.pos++
		}
		if parser.pos == len(parser.input) {
			return node, fmt.Errorf("unterminated Oracle connection value")
		}
		node.value = parser.input[start:parser.pos]
		parser.pos++
	} else {
		start = parser.pos
		for parser.pos < len(parser.input) && parser.input[parser.pos] != ')' {
			parser.pos++
		}
		node.value = strings.TrimSpace(parser.input[start:parser.pos])
	}
	if !parser.consume(')') {
		return node, fmt.Errorf("unbalanced Oracle connect descriptor")
	}
	return node, nil
}

func networkAddress(protocol, host, port string) connectNode {
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") && net.ParseIP(host[1:len(host)-1]) != nil {
		host = host[1 : len(host)-1]
	}
	return connectNode{key: "ADDRESS", value: "", children: []connectNode{
		{key: "PROTOCOL", value: protocol, children: nil},
		{key: "HOST", value: host, children: nil},
		{key: "PORT", value: port, children: nil},
	}}
}

// Expand only explicit network Easy Connect strings. An opaque name could be
// resolved by OCI through tnsnames.ora/LDAP to an unchecked local transport.
func parseNetworkAddress(input string) (connectNode, error) {
	address, query, _ := strings.Cut(input, "?")
	protocol := "TCP"
	explicitNetwork := strings.HasPrefix(address, "//")
	if index := strings.Index(address, "://"); index >= 0 {
		protocol = strings.ToUpper(address[:index])
		address = address[index+3:]
		explicitNetwork = true
	} else {
		address = strings.TrimPrefix(address, "//")
	}
	authority, service, hasService := strings.Cut(address, "/")
	if !explicitNetwork && !hasService && !strings.Contains(authority, ":") {
		return connectNode{}, fmt.Errorf("Oracle connection aliases are unsupported; specify a network address or descriptor")
	}
	descriptor := connectNode{key: "DESCRIPTION", value: "", children: nil}
	groupStart := 0
	for _, hostPort := range strings.Split(authority, ",") {
		host, port := hostPort, "1521"
		hasPort := false
		if strings.HasPrefix(hostPort, "[") {
			closing := strings.IndexByte(hostPort, ']')
			if closing < 0 {
				return descriptor, fmt.Errorf("invalid Oracle IPv6 address")
			}
			host = hostPort[1:closing]
			if closing+1 < len(hostPort) {
				if hostPort[closing+1] != ':' {
					return descriptor, fmt.Errorf("invalid Oracle IPv6 address")
				}
				port = hostPort[closing+2:]
				hasPort = true
			}
		} else if strings.Contains(hostPort, ":") {
			host, port, _ = strings.Cut(hostPort, ":")
			hasPort = true
		}
		descriptor.children = append(descriptor.children, networkAddress(protocol, host, port))
		if hasPort {
			// Easy Connect applies a port to all preceding hosts in its group.
			for index := groupStart; index < len(descriptor.children); index++ {
				descriptor.children[index].children[2].value = port
			}
			groupStart = len(descriptor.children)
		}
	}
	multipleAddresses := len(descriptor.children) > 1
	if hasService {
		serviceName, instance, hasInstance := strings.Cut(service, "/")
		serviceName, server, hasServer := strings.Cut(serviceName, ":")
		if serviceName != "" && !validServiceName(serviceName) || hasInstance && !validServiceName(instance) || hasServer && !validServiceName(server) {
			return descriptor, fmt.Errorf("invalid Oracle service, instance or server name")
		}
		data := connectNode{key: "CONNECT_DATA", value: "", children: []connectNode{{key: "SERVICE_NAME", value: serviceName, children: nil}}}
		if hasServer {
			data.children = append(data.children, connectNode{key: "SERVER", value: server, children: nil})
		}
		if hasInstance {
			data.children = append(data.children, connectNode{key: "INSTANCE_NAME", value: instance, children: nil})
		}
		descriptor.children = append(descriptor.children, data)
	}
	options, err := parseEasyConnectOptions(query)
	if err != nil {
		return descriptor, fmt.Errorf("invalid Oracle Easy Connect parameters: %w", err)
	}
	security := connectNode{key: "SECURITY", value: "", children: nil}
	keys := make([]string, 0, len(options))
	for key := range options {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	hasLoadBalance, hasDNMatch := false, false
	for _, key := range keys {
		option := connectNode{key: key, value: options[key], children: nil}
		switch option.key {
		case "SSL_SERVER_DN_MATCH", "SSL_SERVER_CERT_DN", "SSL_VERSION":
			security.children = append(security.children, option)
			hasDNMatch = hasDNMatch || option.key == "SSL_SERVER_DN_MATCH"
		case "CONNECT_TIMEOUT", "TRANSPORT_CONNECT_TIMEOUT", "RETRY_COUNT", "RETRY_DELAY", "EXPIRE_TIME", "LOAD_BALANCE", "FAILOVER", "SDU", "ENABLE", "RECV_BUF_SIZE", "SEND_BUF_SIZE", "SOURCE_ROUTE":
			descriptor.children = append(descriptor.children, option)
			hasLoadBalance = hasLoadBalance || option.key == "LOAD_BALANCE"
		default:
			return descriptor, fmt.Errorf("unsupported Oracle Easy Connect parameter")
		}
	}
	// Preserve Oracle Easy Connect Plus defaults when expanding to a descriptor.
	if multipleAddresses && !hasLoadBalance {
		descriptor.children = append(descriptor.children, connectNode{key: "LOAD_BALANCE", value: "ON", children: nil})
	}
	if protocol == "TCPS" && !hasDNMatch {
		security.children = append(security.children, connectNode{key: "SSL_SERVER_DN_MATCH", value: "ON", children: nil})
	}
	if len(security.children) != 0 {
		descriptor.children = append(descriptor.children, security)
	}
	return descriptor, nil
}

// Easy Connect parameters are Oracle name/value pairs, not form-encoded URL
// parameters: '+' and '%' are literal characters, and values may be quoted.
func parseEasyConnectOptions(input string) (map[string]string, error) {
	options := make(map[string]string)
	for input != "" {
		key, remaining, found := strings.Cut(input, "=")
		key = strings.ToUpper(strings.TrimSpace(key))
		if !found || !validCipherName(key) {
			return nil, fmt.Errorf("invalid Oracle Easy Connect parameter: use name=value pairs separated by '&'")
		}
		if _, exists := options[key]; exists {
			return nil, fmt.Errorf("duplicate Oracle Easy Connect parameter: specify each parameter only once")
		}
		remaining = strings.TrimSpace(remaining)
		var value string
		if strings.HasPrefix(remaining, "\"") {
			closing := strings.IndexByte(remaining[1:], '"')
			if closing < 0 {
				return nil, fmt.Errorf("unterminated Oracle Easy Connect parameter: close the value with a double quote")
			}
			value = remaining[1 : closing+1]
			remaining = strings.TrimSpace(remaining[closing+2:])
			if remaining != "" && !strings.HasPrefix(remaining, "&") {
				return nil, fmt.Errorf("invalid data after Oracle Easy Connect parameter: separate parameters with '&' after the closing quote")
			}
			input = strings.TrimPrefix(remaining, "&")
		} else {
			value, input, _ = strings.Cut(remaining, "&")
			value = strings.TrimSpace(value)
		}
		options[key] = value
	}
	return options, nil
}
