package qtv

import (
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestDemoFilenamesListsRequestedHash(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "match.mvd"), []byte("abc"), 0600); err != nil {
		t.Fatal(err)
	}
	list, err := buildDemoList(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	sv := &httpSv{qtv: &QTV{}}
	sv.qtv.setDemoList(list)

	for _, tc := range []struct {
		query, want string
	}{
		{"", "match.mvd\n"},
		{"?hash=xxh3", "78af5f94892f3950 match.mvd\n"},
		{"?hash=sha256", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad match.mvd\n"},
	} {
		w := httptest.NewRecorder()
		sv.demosHandlerCompat(w, httptest.NewRequest("GET", "/demo_filenames"+tc.query, nil))
		if got := w.Body.String(); got != tc.want {
			t.Errorf("%q: got %q, want %q", tc.query, got, tc.want)
		}
	}
}
