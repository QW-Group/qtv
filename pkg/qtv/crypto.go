package qtv

import (
	"crypto/sha256"
	"fmt"
	"io"
	"os"

	"github.com/zeebo/xxh3"
)

// Calculates all hashes in a single read of the file.
func hashFile(path string) (Hashes, error) {
	f, err := os.Open(path)
	if err != nil {
		return Hashes{}, err
	}
	defer f.Close()

	xxh3Hash := xxh3.New()
	sha256Hash := sha256.New()
	if _, err := io.Copy(io.MultiWriter(xxh3Hash, sha256Hash), f); err != nil {
		return Hashes{}, err
	}

	return Hashes{
		XXH3:   fmt.Sprintf("%016x", xxh3Hash.Sum64()),
		SHA256: fmt.Sprintf("%x", sha256Hash.Sum(nil)),
	}, nil
}
