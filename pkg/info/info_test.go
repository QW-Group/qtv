package info

import (
	"fmt"
	"slices"
	"testing"
)

func TestInfoKeyOrder(t *testing.T) {
	for _, tc := range []struct {
		name string
		from string      // Applied with FromStr first.
		set  [][2]string // Then applied with Set, in order.
		want string
	}{
		{name: "string", from: `\c\3\a\1\b\2`, want: `\c\3\a\1\b\2`},
		{name: "set", set: [][2]string{{"c", "3"}, {"a", "1"}, {"b", "2"}}, want: `\c\3\a\1\b\2`},
		{name: "set after string", from: `\b\2`, set: [][2]string{{"a", "1"}}, want: `\b\2\a\1`},
		{name: "set again keeps place", from: `\c\3\a\1\b\2`, set: [][2]string{{"c", "4"}}, want: `\c\4\a\1\b\2`},
		{name: "repeated in string", from: `\a\1\b\2\a\3`, want: `\a\3\b\2`},
		{name: "empty value removes", from: `\c\3\a\1\b\2`, set: [][2]string{{"a", ""}}, want: `\c\3\b\2`},
		{name: "removed key set again goes last", from: `\c\3\a\1\b\2`, set: [][2]string{{"a", ""}, {"a", "5"}}, want: `\c\3\b\2\a\5`},
		{name: "removing an absent key", from: `\c\3\a\1`, set: [][2]string{{"b", ""}}, want: `\c\3\a\1`},
		{name: "empty in string takes no place", from: `\c\\a\1`, set: [][2]string{{"c", "3"}}, want: `\a\1\c\3`},
		{name: "empty in string removes", from: `\a\1\b\2\a\`, want: `\b\2`},
		{name: "removed in string and set again", from: `\a\1\b\2\a\\a\3`, want: `\b\2\a\3`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var i Info
			if err := i.FromStr(tc.from); err != nil {
				t.Fatal(err)
			}
			for _, kv := range tc.set {
				if err := i.Set(kv[0], kv[1]); err != nil {
					t.Fatal(err)
				}
			}
			if got := i.String(); got != tc.want {
				t.Fatalf("String() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestInfoKeyOrderReset(t *testing.T) {
	i, err := NewInfoFromStr(`\a\1\b\2`)
	if err != nil {
		t.Fatal(err)
	}
	i.Reset()
	if got := i.String(); got != "" {
		t.Fatalf("String() after Reset = %q, want %q", got, "")
	}
	if err := i.Set("b", "3"); err != nil {
		t.Fatal(err)
	}
	if err := i.Set("a", "4"); err != nil {
		t.Fatal(err)
	}
	if got, want := i.String(), `\b\3\a\4`; got != want {
		t.Fatalf("String() = %q, want %q", got, want)
	}
	if err := i.FromStr(`\c\5\b\6`); err != nil {
		t.Fatal(err)
	}
	if got, want := i.String(), `\c\5\b\6`; got != want {
		t.Fatalf("String() after FromStr = %q, want %q", got, want)
	}
}

func TestInfoKeyOrderZeroValue(t *testing.T) {
	var i Info
	if got := i.String(); got != "" {
		t.Fatalf("zero Info String() = %q, want %q", got, "")
	}
	if err := i.Set("b", "1"); err != nil {
		t.Fatal(err)
	}
	if err := i.Setf("a", "%d", 2); err != nil {
		t.Fatal(err)
	}
	if got, want := i.String(), `\b\1\a\2`; got != want {
		t.Fatalf("zero Info String() = %q, want %q", got, want)
	}

	var its InfoTs
	if got := its.String(); got != "" {
		t.Fatalf("zero InfoTs String() = %q, want %q", got, "")
	}
	if err := its.Set("b", "1"); err != nil {
		t.Fatal(err)
	}
	if err := its.Set("a", "2"); err != nil {
		t.Fatal(err)
	}
	if got, want := its.String(), `\b\1\a\2`; got != want {
		t.Fatalf("zero InfoTs String() = %q, want %q", got, want)
	}
}

func TestInfoKeyOrderPrintList(t *testing.T) {
	i, err := NewInfoFromStr(`\b\1\a\2\c\3\d\`)
	if err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("%-19s %s\n%-19s %s\n%-19s %s\n", "b", "1", "a", "2", "c", "3")
	if got := i.PrintList(); got != want {
		t.Fatalf("PrintList() = %q, want %q", got, want)
	}
	if err := i.Set("a", ""); err != nil {
		t.Fatal(err)
	}
	want = fmt.Sprintf("%-19s %s\n%-19s %s\n", "b", "1", "c", "3")
	if got := i.PrintList(); got != want {
		t.Fatalf("PrintList() after removing a key = %q, want %q", got, want)
	}
}

func TestInfoRemove(t *testing.T) {
	i, err := NewInfoFromStr(`\a\1\b\2`)
	if err != nil {
		t.Fatal(err)
	}
	// Keys that come and go leave nothing behind.
	for n := range 100 {
		key := fmt.Sprintf("k%d", n)
		if err := i.Set(key, "v"); err != nil {
			t.Fatal(err)
		}
		if err := i.Set(key, ""); err != nil {
			t.Fatal(err)
		}
	}
	if err := i.Set("a", ""); err != nil {
		t.Fatal(err)
	}
	if v, ok := i.GetOK("a"); ok {
		t.Fatalf("GetOK of a removed key = %q, true", v)
	}
	if len(i.info) != 1 || !slices.Equal(i.keys, []string{"b"}) {
		t.Fatalf("%d values and keys %q, want only b", len(i.info), i.keys)
	}
	if i.IsEmpty() {
		t.Fatal("IsEmpty() with one key left")
	}
	if err := i.Set("b", ""); err != nil {
		t.Fatal(err)
	}
	if !i.IsEmpty() || len(i.keys) != 0 {
		t.Fatalf("IsEmpty() = %v with keys %q after removing every key", i.IsEmpty(), i.keys)
	}

	// Removing from a zero Info is not an error.
	var zero Info
	if err := zero.Set("a", ""); err != nil {
		t.Fatal(err)
	}
	if got := zero.String(); got != "" {
		t.Fatalf("zero Info String() = %q, want %q", got, "")
	}
}

func TestInfoPack(t *testing.T) {
	for _, tc := range []struct {
		name   string
		from   string
		size   int
		first  []string
		packed string
		rest   []Pair
	}{
		{name: "empty", size: 511},
		{name: "all fit", from: `\a\1\b\2`, size: 511, packed: `\a\1\b\2`},
		{name: "exact size", from: `\a\1\bb\22`, size: 10, packed: `\a\1\bb\22`},
		{name: "whole pairs only", from: `\a\1\bb\22`, size: 9, packed: `\a\1`, rest: []Pair{{"bb", "22"}}},
		{name: "later pair after a skipped one", from: `\a\1\long\value\c\3`, size: 10, packed: `\a\1\c\3`, rest: []Pair{{"long", "value"}}},
		{name: "nothing fits", from: `\a\1\b\2`, size: 3, rest: []Pair{{"a", "1"}, {"b", "2"}}},
		{name: "first", from: `\a\1\b\2\c\3`, size: 511, first: []string{"c", "b"}, packed: `\c\3\b\2\a\1`},
		{name: "first repeated or absent", from: `\a\1\b\2`, size: 511, first: []string{"b", "x", "b"}, packed: `\b\2\a\1`},
		{name: "first does not fit", from: `\a\1\b\2\c\333`, size: 5, first: []string{"c", "b"}, packed: `\b\2`, rest: []Pair{{"c", "333"}, {"a", "1"}}},
		{name: "empty values in neither", from: `\a\\b\2\c\`, size: 3, first: []string{"a"}, rest: []Pair{{"b", "2"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var i Info
			if err := i.FromStr(tc.from); err != nil {
				t.Fatal(err)
			}
			packed, rest := i.Pack(tc.size, tc.first...)
			if packed != tc.packed {
				t.Fatalf("packed = %q, want %q", packed, tc.packed)
			}
			if !slices.Equal(rest, tc.rest) {
				t.Fatalf("rest = %q, want %q", rest, tc.rest)
			}
			its, err := NewInfoTsFromStr(tc.from)
			if err != nil {
				t.Fatal(err)
			}
			if packed, rest := its.Pack(tc.size, tc.first...); packed != tc.packed || !slices.Equal(rest, tc.rest) {
				t.Fatalf("InfoTs packed = %q, rest = %q, want %q, %q", packed, rest, tc.packed, tc.rest)
			}
		})
	}
}
