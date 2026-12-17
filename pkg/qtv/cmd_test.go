package qtv

import (
	"os"
	"strings"
	"testing"
)

func TestCommandParseErrors(t *testing.T) {
	q := queueTestQTV()
	q.cmd.Set("hostname initial; hostname Bob's QTV\nhostname \"bad\\q\"; hostname \"Bob's QTV\"")
	err := q.cmd.Exec()
	if err == nil {
		t.Fatal("missing parse errors")
	}
	got := getCmdErrorsAsString(err)
	for _, want := range []string{"2 errors occurred", "console:1:31: literal not terminated", "console:2:10: invalid char escape"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in %q", want, got)
		}
	}
	if strings.Contains(got, "Bob") || q.hostName() != "Bob's QTV" {
		t.Fatalf("errors %q, hostname %q", got, q.hostName())
	}
}

func TestCommandErrorAfterSeparator(t *testing.T) {
	for _, tt := range []struct{ input, location string }{
		{"hostname ok\n\xffbad", "console:2:1:"},
		{"hostname ok;\x00bad", "console:1:13:"},
	} {
		q := queueTestQTV()
		q.cmd.Set(tt.input)
		err := q.cmd.Exec()
		if err == nil || !strings.Contains(err.Error(), tt.location) || q.hostName() != "ok" {
			t.Errorf("%q: expected error at %s and hostname ok, got %v and %q", tt.input, tt.location, err, q.hostName())
		}
	}
}

func TestExecParseErrors(t *testing.T) {
	t.Chdir(t.TempDir())
	// Neither file has a trailing newline. Resume at the caller's next command.
	for name, text := range map[string]string{
		"outer.cfg": "hostname initial\nexec inner\nhostname \"unfinished\nhostname \"$hostname outer\"",
		"inner.cfg": "// comment\nhostname \"$hostname inner\"\nhostname Bob's QTV",
	} {
		if err := os.WriteFile(name, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	q := queueTestQTV()
	q.cmd.Set("exec outer; hostname \"$hostname done\"")
	err := q.cmd.Exec()
	if err == nil {
		t.Fatal("missing config errors")
	}
	got := getCmdErrorsAsString(err)
	if !strings.Contains(got, "inner.cfg:3:13:") || !strings.Contains(got, "outer.cfg:3:10:") {
		t.Errorf("wrong locations: %s", got)
	}
	if q.hostName() != "initial inner outer done" {
		t.Fatalf("hostname %q", q.hostName())
	}
}

func TestCommandInputOrder(t *testing.T) {
	q := queueTestQTV()
	q.cmd.Register("insert", func(q *QTV, _ *qCmdArgs) error {
		q.cmd.Append(`hostname "$hostname last"`)
		q.cmd.Prepend(`hostname "$hostname first"`)
		return nil
	})
	q.cmd.Set(`hostname start; insert; hostname "$hostname middle"`)
	if err := q.cmd.Exec(); err != nil {
		t.Fatal(err)
	}
	if got := q.hostName(); got != "start first middle last" {
		t.Fatalf("hostname %q", got)
	}
}
