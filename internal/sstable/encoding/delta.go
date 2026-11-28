/*
Keys in SSTable are sorted and often share common prefixes.
Delta encoding stores only the unique suffix of each key,
along with the length of the common prefix, to save space on disk.
*/
package encoding

import (
	"errors"
	"io"
)

func commonPrefix(a, b string) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}

	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

func EncodeDelta(w io.Writer, prev, curr string) error {
	prefixLen := commonPrefix(prev, curr)
	suffix := curr[prefixLen:]

	if err := EncodeUvarint(w, uint64(prefixLen)); err != nil {
		return err
	}
	if err := EncodeUvarint(w, uint64(len(suffix))); err != nil {
		return err
	}

	_, err := w.Write([]byte(suffix))
	return err
}

func DecodeDelta(r io.Reader, prev string) (string, error) {
	prefixLen, err := DecodeUvarint(r)
	if err != nil {
		return "", err
	}
	suffixLen, err := DecodeUvarint(r)
	if err != nil {
		return "", err
	}
	suffix := make([]byte, suffixLen)
	_, err = io.ReadFull(r, suffix)
	if err != nil {
		return "", err
	}
	if prefixLen > uint64(len(prev)) {
		return "", errors.New("delta prefix longer than previous key")
	}
	return prev[:prefixLen] + string(suffix), nil
}
