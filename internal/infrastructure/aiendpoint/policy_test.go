package aiendpoint

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
)

func TestApprove(t *testing.T) {
	p, err := New([]Rule{{BaseURL: "https://api.example.com/v1", Public: true}})
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{"https://api.example.com/v1", "https://API.example.com:443/v1/"} {
		e, err := p.Approve(raw)
		if err != nil || e.BaseURL() != "https://api.example.com/v1" || e.AllowsUnauthenticated() {
			t.Fatalf("approve %q: %v", raw, err)
		}
	}
	for _, raw := range []string{"http://api.example.com/v1", "https://api.example.com:8443/v1", "https://api.example.com/v2", "https://api.example.com.evil.test/v1", "https://api.example.com@evil.test/v1", "https://api.example.com/v1?key=x", "https://api.example.com/v1#x", "https://api.example.com/%76%31", "https://api.example.com/other/../v1", "https://api.example.com./v1", "https://2130706433/v1", "https://api.example.com//v1", "https://api.example.com:0443/v1"} {
		if _, err := p.Approve(raw); !errors.Is(err, ErrNotAllowed) {
			t.Fatalf("accepted %q: %v", raw, err)
		}
	}
	if _, err := (Policy{}).Approve("https://api.example.com/v1"); !errors.Is(err, ErrNotAllowed) {
		t.Fatal("empty policy permitted a destination")
	}
}

func TestPrivateRules(t *testing.T) {
	for _, raw := range []string{"127.0.0.1", "10.12.0.5", "fd12::5"} {
		ip := netip.MustParseAddr(raw)
		if _, err := New([]Rule{{BaseURL: "https://inference.internal/v1", PrivateIPs: []netip.Addr{ip}}}); err != nil {
			t.Fatalf("private %s: %v", raw, err)
		}
	}
	for _, raw := range []string{"169.254.169.254", "100.100.100.200", "fd00:ec2::254", "168.63.129.16", "0.0.0.0", "::", "::ffff:127.0.0.1", "8.8.8.8", "224.0.0.1", "fe80::1"} {
		if _, err := New([]Rule{{BaseURL: "https://inference.internal/v1", PrivateIPs: []netip.Addr{netip.MustParseAddr(raw)}}}); !errors.Is(err, ErrNotAllowed) {
			t.Fatalf("allowed forbidden IP %s", raw)
		}
	}
	loop := netip.MustParseAddr("127.0.0.1")
	if _, err := New([]Rule{{BaseURL: "http://127.0.0.1:8080/v1", PrivateIPs: []netip.Addr{loop}, AllowUnauthenticated: true}}); err != nil {
		t.Fatal(err)
	}
	if _, err := New([]Rule{{BaseURL: "http://inference.internal:8080/v1", PrivateIPs: []netip.Addr{loop}, AllowUnauthenticated: true}}); !errors.Is(err, ErrNotAllowed) {
		t.Fatal("nonliteral HTTP endpoint allowed")
	}
}

func TestPinnedDial(t *testing.T) {
	p, err := New([]Rule{{BaseURL: "https://api.example.com/v1", Public: true}})
	if err != nil {
		t.Fatal(err)
	}
	e, err := p.Approve("https://api.example.com/v1")
	if err != nil {
		t.Fatal(err)
	}
	ip := netip.MustParseAddr("8.8.8.8")
	for _, tc := range []struct {
		name, address string
		ips           []netip.Addr
		wantCalls     int
	}{
		{"allowed", "api.example.com:443", []netip.Addr{ip}, 1},
		{"rebind", "api.example.com:443", []netip.Addr{netip.MustParseAddr("127.0.0.1")}, 0},
		{"mixed", "api.example.com:443", []netip.Addr{ip, netip.MustParseAddr("169.254.169.254")}, 0},
		{"mapped", "api.example.com:443", []netip.Addr{netip.MustParseAddr("::ffff:10.1.2.3")}, 0},
		{"reserved", "api.example.com:443", []netip.Addr{netip.MustParseAddr("192.0.2.1")}, 0},
		{"wrong port", "api.example.com:80", []netip.Addr{ip}, 0},
		{"wrong host", "evil.test:443", []netip.Addr{ip}, 0},
		{"too many answers", "api.example.com:443", make([]netip.Addr, maxAnswers+1), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			lookup := func(_ context.Context, _, host string) ([]netip.Addr, error) {
				if host != "api.example.com" {
					t.Fatalf("lookup %s", host)
				}
				return tc.ips, nil
			}
			connect := func(_ context.Context, _, target string) (net.Conn, error) {
				calls++
				if target != "8.8.8.8:443" {
					t.Fatalf("unpinned target %q", target)
				}
				a, b := net.Pipe()
				b.Close()
				return a, nil
			}
			c, err := e.dial(context.Background(), "tcp", tc.address, lookup, connect)
			if c != nil {
				c.Close()
			}
			if calls != tc.wantCalls || (err == nil) != (tc.wantCalls > 0) {
				t.Fatalf("calls=%d err=%v", calls, err)
			}
		})
	}
}

func TestPrivateDialDoesNotTrustUnlistedIP(t *testing.T) {
	p, err := New([]Rule{{BaseURL: "https://inference.internal/v1", PrivateIPs: []netip.Addr{netip.MustParseAddr("10.1.2.3")}}})
	if err != nil {
		t.Fatal(err)
	}
	e, err := p.Approve("https://inference.internal/v1")
	if err != nil {
		t.Fatal(err)
	}
	if !e.allows(netip.MustParseAddr("10.1.2.3")) || e.allows(netip.MustParseAddr("10.1.2.4")) || e.allows(netip.MustParseAddr("8.8.8.8")) {
		t.Fatal("private endpoint policy widened")
	}
}

func TestDynamicApprovalIntersectsRegistryScope(t *testing.T) {
	d, err := NewDynamic(DynamicOptions{AllowPublicHTTPS: true, AllowLoopbackHTTP: true,
		ApprovedPrivate: []Rule{{BaseURL: "https://local.example.invalid/v1", PrivateIPs: []netip.Addr{netip.MustParseAddr("10.0.0.10")}}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		endpoint, scope string
		valid bool
	}{
		{"https://api.example.invalid/v1", "public", true},
		{"https://api.example.invalid/v1", "private_approved", false},
		{"https://local.example.invalid/v1", "private_approved", true},
		{"https://local.example.invalid/v1", "public", false},
		{"http://127.0.0.1:11434", "private_approved", false},
		{"https://api.example.invalid/v1", "", true},
		{"https://api.example.invalid/v1", "unknown", false},
	} {
		if _, err := d.ApproveScoped(tc.endpoint, tc.scope); (err == nil) != tc.valid {
			t.Fatalf("%+v: %v", tc, err)
		}
	}
}
