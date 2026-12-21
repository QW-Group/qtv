package qtv

import "testing"

func TestSourceFromServerAddress(t *testing.T) {
	for server, want := range map[string]string{
		"tcp:game:27500":                 "",
		"tcp:@relay:28000":               "",
		"tcp:game:27500@relay:28000":     "tcp:game:27500",
		"tcp:tcp:game:27500@relay:28000": "tcp:game:27500",
		"tcp:5@relay:28000":              "5",
		"tcp:5@near:28000@far:28000":     "tcp:5@near:28000",
		"tcp:game:27500@a:28000@b:28000": "tcp:game:27500@a:28000",
		"file:match.mvd@relay:28000":     "file:match.mvd",
		"tcp:file:match.mvd@relay:28000": "file:match.mvd",
	} {
		us := &uStream{server: server}
		if got := us.sourceFromServerAddress(); got != want {
			t.Errorf("source for %q = %q, want %q", server, got, want)
		}
	}
}

func TestSourceWithProtocol(t *testing.T) {
	for src, want := range map[string]string{
		"game:27500":             "tcp:game:27500",
		"[::1]:27500":            "tcp:[::1]:27500",
		"game:27500@relay:28000": "tcp:game:27500@relay:28000",
		"5@relay:28000":          "tcp:5@relay:28000",
		"5":                      "5",
		"tcp:game:27500":         "tcp:game:27500",
		"file:match.mvd":         "file:match.mvd",
		"unknown":                "unknown",
		"bad@relay:28000":        "bad@relay:28000",
		"game:65536":             "game:65536",
		":27500":                 ":27500",
	} {
		if got := sourceWithProtocol(src); got != want {
			t.Errorf("sourceWithProtocol(%q) = %q, want %q", src, got, want)
		}
	}
}
