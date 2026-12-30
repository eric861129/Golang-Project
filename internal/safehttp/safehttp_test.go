package safehttp_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"

	"github.com/eric861129/Golang-Project/internal/safehttp"
)

func TestIsPublic(t *testing.T) {
	t.Parallel()
	tests := map[string]bool{
		"8.8.8.8":              true,
		"2606:4700:4700::1111": true,

		"127.0.0.1":              false,
		"10.1.2.3":               false,
		"172.16.0.1":             false,
		"192.168.1.1":            false,
		"169.254.169.254":        false, // cloud metadata service
		"100.64.0.1":             false,
		"0.0.0.0":                false,
		"224.0.0.1":              false,
		"255.255.255.255":        false,
		"::1":                    false,
		"::":                     false,
		"fe80::1":                false,
		"fc00::1":                false,
		"fd00:ec2::254":          false, // cloud metadata service over IPv6
		"::ffff:127.0.0.1":       false,
		"::ffff:169.254.169.254": false,
		"::127.0.0.1":            false,
		"64:ff9b::7f00:1":        false, // NAT64 form of 127.0.0.1
		"2002:7f00:1::":          false, // 6to4 form of 127.0.0.1
	}
	for input, want := range tests {
		if got := safehttp.IsPublic(netip.MustParseAddr(input)); got != want {
			t.Errorf("IsPublic(%s) = %v, want %v", input, got, want)
		}
	}
}

func TestValidateURL(t *testing.T) {
	t.Parallel()
	tests := []struct {
		url           string
		allowInsecure bool
		wantErr       string // substring, empty means valid
	}{
		{url: "https://example.com/hooks?tenant=1"},
		{url: "http://localhost:8080/hooks", allowInsecure: true},
		{url: "http://example.com", wantErr: "https"},
		{url: "ftp://example.com", allowInsecure: true, wantErr: "https"},
		{url: "https://", wantErr: "host"},
		{url: "https://user:pass@example.com", wantErr: "credentials"},
		{url: "https://example.com/#part", wantErr: "fragment"},
		{url: "https://127.0.0.1/", wantErr: "not public"},
		{url: "https://[::1]/", wantErr: "not public"},
		{url: "https://exa mple.com", wantErr: "valid URL"},
	}
	for _, tt := range tests {
		err := safehttp.ValidateURL(tt.url, tt.allowInsecure)
		switch {
		case tt.wantErr == "" && err != nil:
			t.Errorf("ValidateURL(%q) = %v, want nil", tt.url, err)
		case tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)):
			t.Errorf("ValidateURL(%q) = %v, want an error containing %q", tt.url, err, tt.wantErr)
		}
	}
}

// "localhost" passes no literal address check, so only the check at connect
// time can stop it. This is the same path a DNS rebinding attack takes.
func TestClientBlocksHostNamesThatResolveToPrivateAddresses(t *testing.T) {
	t.Parallel()
	reached := false
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached = true }))
	defer server.Close()

	target := strings.Replace(server.URL, "127.0.0.1", "localhost", 1)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, target, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := safehttp.NewClient(false).Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}
	if !errors.Is(err, safehttp.ErrBlockedAddress) {
		t.Errorf("err = %v, want ErrBlockedAddress", err)
	}
	if reached {
		t.Error("the request reached a loopback server")
	}
}

func TestClientDoesNotFollowRedirects(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.RedirectHandler("/elsewhere", http.StatusFound))
	defer server.Close()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := safehttp.NewClient(true).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusFound {
		t.Errorf("status = %d, want the redirect itself", resp.StatusCode)
	}
}
