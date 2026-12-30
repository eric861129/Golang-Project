// Package safehttp builds HTTP clients for URLs supplied by users. The client
// refuses to connect to anything but public addresses, which closes the
// server-side request forgery hole every webhook sender has by nature.
package safehttp

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"syscall"
	"time"
)

// ErrBlockedAddress is returned when a URL points at a non-public address.
var ErrBlockedAddress = errors.New("target address is not public")

// blocked lists special purpose ranges that netip has no predicate for.
// Source: the IANA special-purpose address registries.
var blocked = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),       // "this network"
	netip.MustParsePrefix("100.64.0.0/10"),   // carrier-grade NAT
	netip.MustParsePrefix("192.0.0.0/24"),    // IETF protocol assignments
	netip.MustParsePrefix("192.0.2.0/24"),    // documentation
	netip.MustParsePrefix("198.18.0.0/15"),   // benchmarking
	netip.MustParsePrefix("198.51.100.0/24"), // documentation
	netip.MustParsePrefix("203.0.113.0/24"),  // documentation
	netip.MustParsePrefix("240.0.0.0/4"),     // reserved, and broadcast
	// These IPv6 ranges can embed an IPv4 address, private ones included.
	netip.MustParsePrefix("::/96"),        // IPv4-compatible (deprecated)
	netip.MustParsePrefix("64:ff9b::/96"), // NAT64
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("2001::/32"), // Teredo
	netip.MustParsePrefix("2002::/16"), // 6to4
	netip.MustParsePrefix("2001:db8::/32"),
}

// IsPublic reports whether addr is a globally routable unicast address.
func IsPublic(addr netip.Addr) bool {
	addr = addr.Unmap() // ::ffff:127.0.0.1 is 127.0.0.1
	if !addr.IsGlobalUnicast() || addr.IsPrivate() {
		return false // also covers loopback, link-local, multicast, unspecified
	}
	for _, prefix := range blocked {
		if prefix.Contains(addr) {
			return false
		}
	}
	return true
}

// ValidateURL checks a user supplied URL when it is registered. It exists to
// give early, readable errors. The real defence is the check at connect time,
// because a host name can resolve to a different address later.
func ValidateURL(raw string, allowInsecure bool) error {
	u, err := url.Parse(raw)
	if err != nil {
		return errors.New("is not a valid URL")
	}
	switch {
	case u.Scheme != "https" && (u.Scheme != "http" || !allowInsecure):
		return errors.New("must use https")
	case u.Hostname() == "":
		return errors.New("must include a host")
	case u.User != nil:
		return errors.New("must not include credentials")
	case u.Fragment != "":
		return errors.New("must not include a fragment")
	}
	if addr, err := netip.ParseAddr(u.Hostname()); err == nil && !allowInsecure && !IsPublic(addr) {
		return ErrBlockedAddress
	}
	return nil
}

// NewClient returns a client that never follows redirects and, unless
// allowInsecure is set, only connects to public addresses.
//
// The address check runs in the dialer, after DNS resolution and on the exact
// address about to be connected to. Checking the host name beforehand would
// leave a gap for DNS rebinding.
func NewClient(allowInsecure bool) *http.Client {
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	if !allowInsecure {
		dialer.Control = refuseNonPublic
	}
	return &http.Client{
		Transport: &http.Transport{
			Proxy:                  nil, // a proxy would resolve and connect for us
			DialContext:            dialer.DialContext,
			ForceAttemptHTTP2:      true,
			MaxIdleConns:           256,
			MaxIdleConnsPerHost:    16,
			IdleConnTimeout:        90 * time.Second,
			TLSHandshakeTimeout:    5 * time.Second,
			MaxResponseHeaderBytes: 64 << 10,
		},
		// A redirect could lead anywhere and would replay a signed body to a
		// URL that nobody registered, so it is reported as a failure instead.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func refuseNonPublic(_, address string, _ syscall.RawConn) error {
	target, err := netip.ParseAddrPort(address)
	if err != nil {
		return fmt.Errorf("%w: %s", ErrBlockedAddress, address)
	}
	if !IsPublic(target.Addr()) {
		return fmt.Errorf("%w: %s", ErrBlockedAddress, target.Addr())
	}
	return nil
}
