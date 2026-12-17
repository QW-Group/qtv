package qtv

import (
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDemoFileNames(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.Mkdir("demos", 0700); err != nil {
		t.Fatal(err)
	}
	q := queueTestQTV()
	for _, name := range []string{"a+b.mvd", "a b.mvd", "a%b.mvd", "a[b].mvd", "a%2Bb.mvd"} {
		if err := os.WriteFile(filepath.Join("demos", name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ source, want string }{
		{"a+b.mvd", "a+b.mvd"},
		{"a%b.mvd", "a%b.mvd"},
		{"a%2Bb.mvd", "a+b.mvd"},
		{"a%20b.mvd", "a b.mvd"},
		{"a%25b.mvd", "a%b.mvd"},
		{"a%5Bb%5D.mvd", "a[b].mvd"},
		{"a%252Bb.mvd", "a%2Bb.mvd"},
	} {
		t.Run(tc.source, func(t *testing.T) {
			stream, err := newUStreamFile(q, "file:"+tc.source)
			if err != nil {
				t.Fatal(err)
			}
			if err := stream.Open(t.Context()); err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			if got := filepath.Base(stream.file.Name()); got != tc.want {
				t.Fatalf("opened %q, want %q", got, tc.want)
			}
		})
	}
}

func TestDemoListEscapesLiteralPercent(t *testing.T) {
	q := queueTestQTV()
	sv := newHttpSv(q)
	if err := sv.prepare(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "a%2Bb.mvd")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	q.setDemoList([]DemoListItem{{FileInfo: info}})
	w := httptest.NewRecorder()
	sv.demosHandler(w, httptest.NewRequest("GET", "/demolist/", nil))
	for _, link := range []string{"qw://file:a%252Bb.mvd@", "/demos/a%252Bb.mvd"} {
		if !strings.Contains(w.Body.String(), link) {
			t.Errorf("missing link %q", link)
		}
	}
}
