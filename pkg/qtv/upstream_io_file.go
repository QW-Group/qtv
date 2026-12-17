package qtv

import (
	"context"
	"errors"
	"net/url"
	"os"
	"path/filepath"

	"github.com/hashicorp/go-multierror"
	"github.com/qw-group/qtv/pkg/qfs"
)

//
// Abstraction around file IO for upstream.
//

type uStreamFile struct {
	name string
	qtv  *QTV
	file *os.File
}

func newUStreamFile(qtv *QTV, server string) (ust *uStreamFile, err error) {
	defer func() { err = multierror.Prefix(err, "newUStreamFile:") }()

	addr, err := addressFromServerStr("file:", server)
	if err != nil {
		return nil, err
	}
	// Both literal demo names and URL paths arrive here. Keep '+' literal,
	// and accept a bare '%' in a name that isn't URL-encoded.
	if decoded, err := url.PathUnescape(addr); err == nil {
		addr = decoded
	}
	if filepath.Ext(addr) != ".mvd" {
		return nil, errors.New("only mvd file extension supported")
	}

	return &uStreamFile{
		name: addr,
		qtv:  qtv,
	}, nil
}

func (ust *uStreamFile) Open(ctx context.Context) (err error) {
	defer func() { err = multierror.Prefix(err, "uStreamFile.Open:") }()

	ust.Close()

	f, _, err := qfs.Open(ust.qtv.demoDir(), ust.name)
	if err != nil {
		return err
	}
	ust.file = f
	return nil
}

func (ust *uStreamFile) Close() error {
	if ust.file == nil {
		return nil
	}
	return multierror.Prefix(ust.file.Close(), "uStreamFile.Close:")
}

func (ust *uStreamFile) Read(b []byte) (n int, err error) {
	n, err = ust.file.Read(b)
	return n, multierror.Prefix(err, "uStreamFile.read:")
}

func (ust *uStreamFile) Write(p []byte) (n int, err error) {
	// In case of the file we does not really write anything.
	return len(p), nil
}
