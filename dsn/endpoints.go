package dsn

import (
	"errors"
	"net/url"
	"strings"
)

// parseEndpoints preserves multi-endpoint construction on Go 1.26, whose
// strict-colon parser rejects the complete authority. Every component is still
// parsed by net/url, including credentials, escaping, paths and endpoint ports.
// Parsing each authority preserves endpoint validation without changing
// process-wide URL settings.
func parseEndpoints(raw string) (*url.URL, error) {
	parsed, originalErr := url.Parse(raw)
	marker := strings.Index(raw, "://")
	if marker < 0 {
		return parsed, originalErr
	}
	start := marker + 3
	end := len(raw)
	if i := strings.IndexAny(raw[start:], "/?#"); i >= 0 {
		end = start + i
	}
	authority := raw[start:end]
	info, hosts := "", authority
	if at := strings.LastIndex(authority, "@"); at >= 0 {
		info, hosts = authority[:at+1], authority[at+1:]
	}
	if !strings.Contains(hosts, ",") {
		return parsed, originalErr
	}
	endpoints := strings.Split(hosts, ",")
	decoded := make([]string, 0, len(endpoints))
	// Parse the complete non-host structure once, retaining the native userinfo,
	// path, query and fragment validation. Empty list components remain empty.
	parsed, err := url.Parse(raw[:start] + info + endpoints[0] + raw[end:])
	if err != nil {
		return nil, err
	}
	decoded = append(decoded, parsed.Host)
	for _, host := range endpoints[1:] {
		part, err := url.Parse(raw[:start] + host)
		if err != nil {
			return nil, err
		}
		if part.User != nil || part.Path != "" || part.RawQuery != "" || part.Fragment != "" {
			return nil, errors.New("invalid endpoint authority")
		}
		decoded = append(decoded, part.Host)
	}
	parsed.Host = strings.Join(decoded, ",")
	return parsed, nil
}
