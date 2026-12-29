package weftremote

import (
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"unicode/utf8"

	"shuttle/internal/ledger"
)

// The client headers of weft-service/v2 §4.4.
const (
	deviceIDHeader   = "Weft-Device-Id"
	deviceNameHeader = "Weft-Device-Name"
	platformHeader   = "Weft-Platform"
	buildHeader      = "Weft-Build"

	platformMacOS = "macOS"
	platformIOS   = "iOS"

	deviceNameLimit = 64
)

// weftUserAgent is the User-Agent URLSession sends for the Weft app, which
// names an app from before the client headers. It opens with the bundle's
// CFBundleName, "Weft" on the Mac and "weft" on iPhone, then its
// CFBundleVersion or "(unknown version)" where it carries none. The run map
// ("WeftMap") and the CLI ("weft-operator") are not the app and do not match.
var weftUserAgent = regexp.MustCompile(`^(Weft|weft)(?:/(\S+)| \(unknown version\)) CFNetwork/\S+ Darwin/`)

var clientBuild = regexp.MustCompile(`^(?:[0-9]{1,18}|dev)$`)

// recordClient records the Weft client r came from, and nothing for any other
// caller. The headers are a report and never a credential (§4.4), so nothing
// here, a ledger that cannot be written included, changes r's answer.
func (s *Service) recordClient(r *http.Request) {
	report := ledger.WeftClientReport{}
	report.IP, _, _ = net.SplitHostPort(r.RemoteAddr)
	if id := clientHeader(r, deviceIDHeader); validProtocolID(id) {
		report.Device = id
	}
	report.Name = deviceName(clientHeader(r, deviceNameHeader))
	if platform := clientHeader(r, platformHeader); oneOf(platform, platformMacOS, platformIOS) {
		report.Platform = platform
	}
	if build := clientHeader(r, buildHeader); clientBuild.MatchString(build) {
		report.Build = build
	}
	app := weftUserAgent.FindStringSubmatch(r.UserAgent())
	if app != nil && report.Build == "" && clientBuild.MatchString(app[2]) {
		report.Build = app[2]
	}
	if report.Device == "" {
		if app == nil {
			return
		}
		if report.Platform == "" {
			report.Platform = platformMacOS
			if app[1] == "weft" {
				report.Platform = platformIOS
			}
		}
		if report.Name == "" {
			report.Name = report.IP
		}
	}
	if err := s.store.RecordWeftClient(report); err != nil {
		s.log.Printf("weft service: record client: %v", err)
	}
}

// clientHeader is r's one value for name, "" where it is missing or repeated.
func clientHeader(r *http.Request, name string) string {
	values := r.Header.Values(name)
	if len(values) != 1 {
		return ""
	}
	return values[0]
}

// deviceName decodes a Weft-Device-Name, "" for one not of §4.4's form. Only
// one encoding of a name is of the form, so a value that does not encode back
// to itself is refused.
func deviceName(value string) string {
	name, err := url.PathUnescape(value)
	if err != nil || !utf8.ValidString(name) || utf8.RuneCountInString(name) > deviceNameLimit ||
		strings.TrimSpace(name) == "" || encodeDeviceName(name) != value {
		return ""
	}
	return name
}

func encodeDeviceName(name string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	for i := range len(name) {
		c := name[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || strings.IndexByte("-._~", c) >= 0 {
			b.WriteByte(c)
		} else {
			b.Write([]byte{'%', hex[c>>4], hex[c&0xf]})
		}
	}
	return b.String()
}
