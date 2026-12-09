package info

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/hashicorp/go-multierror"
)

//
// Classic Quake info strings manipulation.
//

const (
	MAX_INFO_KEY = 64
)

var (
	ErrTooLong   = errors.New("info: too long name or value")
	ErrEmptyName = errors.New("info: empty name")
	ErrBadChars  = errors.New("info: bad characters inside name or value")
)

// Info strings storage object.
type Info struct {
	info map[string]string
	keys []string // Keys of info in the order they were set.
}

// Allocate new info strings object.
func NewInfo() *Info {
	info := &Info{}
	info.Reset()
	return info
}

// Allocate new info strings object from string, str is in form of `\key1\value1\key2\value2`.
func NewInfoFromStr(str string) (*Info, error) {
	info := NewInfo()
	err := info.FromStr(str)
	return info, err
}

// Remove all info strings from the inforstring object.
func (info *Info) Reset() {
	*info = Info{
		info: map[string]string{},
	}
}

// Return true if info string object contains nothing.
func (info *Info) IsEmpty() bool {
	return len(info.info) == 0
}

// Get info string value for key name.
func (info *Info) Get(name string) string {
	value, _ := info.GetOK(name)
	return value
}

// Get info string value for key name with OK idiom.
func (info *Info) GetOK(name string) (value string, ok bool) {
	value, ok = info.info[name]
	return value, ok
}

var (
	badChars = "\\\"\r\n$;"
)

// Validate string.
func strHasInvalidBytes(s string) bool {
	if strings.ContainsAny(s, badChars) {
		return true
	}
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b == '\\'+128 || b <= 13 {
			return true
		}
	}
	return false
}

// Set info string value for key name, an empty value removes the key.
func (info *Info) set(name string, value string) error {
	if name == "" {
		return ErrEmptyName
	}

	if len(name) >= MAX_INFO_KEY || len(value) >= MAX_INFO_KEY {
		return ErrTooLong
	}

	if strHasInvalidBytes(name) || strHasInvalidBytes(value) {
		return ErrBadChars
	}

	if info.info == nil {
		info.Reset() // Allow using nil value.
	}

	_, known := info.info[name]
	if value == "" {
		if known {
			delete(info.info, name)
			i := slices.Index(info.keys, name)
			info.keys = slices.Delete(info.keys, i, i+1)
		}
		return nil
	}
	if !known {
		info.keys = append(info.keys, name)
	}
	info.info[name] = value

	return nil
}

// Set info string value for key name, an empty value removes the key.
func (info *Info) Set(name string, a ...interface{}) error {
	v := fmt.Sprint(a...)
	err := info.set(name, v)
	return multierror.Prefix(err, "Info.Set:")
}

// Set info string value for key name.
func (info *Info) Setf(name string, format string, a ...interface{}) error {
	v := fmt.Sprintf(format, a...)
	err := info.set(name, v)
	return multierror.Prefix(err, "Info.Setf:")
}

// FromStr converts string like this: `\key1\value1\key2\value2` into map.
func (info *Info) FromStr(str string) (mErr error) {
	defer func() { mErr = multierror.Prefix(mErr, "Info.FromStr:") }()

	info.Reset()
	if str == "" {
		return nil
	}

	tokens := strings.Split(str, "\\")
	if len(tokens) < 3 || tokens[0] != "" {
		// First token should always be empty.
		mErr = multierror.Append(mErr, errors.New("invalid userinfo"))
		return mErr
	}
	tokens = tokens[1:]
	for i := 0; i+1 < len(tokens); i += 2 {
		name := tokens[i]
		value := tokens[i+1]
		err := info.Set(name, value)
		if err != nil {
			mErr = multierror.Append(mErr, err)
			continue
		}
	}
	return mErr
}

// Pair is one key of an info string and its value.
type Pair struct{ Key, Value string }

// Pack returns the whole pairs that fit a string of at most size bytes, trying the keys
// named in first before the others, and the pairs that did not fit in the order tried.
func (info *Info) Pack(size int, first ...string) (packed string, rest []Pair) {
	var b strings.Builder
	add := func(key string) {
		value := info.info[key]
		if value == "" {
			return
		}
		if b.Len()+len(key)+len(value)+2 > size {
			rest = append(rest, Pair{Key: key, Value: value})
			return
		}
		b.WriteByte('\\')
		b.WriteString(key)
		b.WriteByte('\\')
		b.WriteString(value)
	}
	for i, key := range first {
		if !slices.Contains(first[:i], key) {
			add(key)
		}
	}
	for _, key := range info.keys {
		if !slices.Contains(first, key) {
			add(key)
		}
	}
	return b.String(), rest
}

// String converts map to the string like this: `\key1\value1\key2\value2`.
func (info *Info) String() string {
	tokens := make([]string, 0, len(info.info)+1)
	tokens = append(tokens, "")
	for _, k := range info.keys {
		tokens = append(tokens, k)
		tokens = append(tokens, info.info[k])
	}
	str := strings.Join(tokens, "\\")
	return str
}

// PrintList print map as human readable list.
func (info *Info) PrintList() string {
	var b strings.Builder

	for _, k := range info.keys {
		fmt.Fprintf(&b, "%-19s %s\n", k, info.info[k])
	}

	return b.String()
}
