// Varint reduces space on disk for small values and enables efficient SSTable format.
package encoding

import (
	"errors"
	"io"
)

func EncodeUvarint(w io.Writer, x uint64) error {
	var buf [10]byte
	i := 0

	for x >= 0x80 {
		buf[i] = byte(x) | 0x80
		x >>= 7
		i++
	}
	buf[i] = byte(x)
	_, err := w.Write(buf[:i+1])
	return err
}

func DecodeUvarint(r io.Reader) (uint64, error) {
	var x uint64
	var s uint
	var buf [1]byte

	for i := 0; i < 10; i++ {
		_, err := r.Read(buf[:])
		if err != nil {
			return 0, err
		}
		b := buf[0]
		if b < 0x80 {
			if i == 9 && b > 1 {
				return 0, errors.New("varint overflows a 64-bit integer")
			}
			return x | uint64(b)<<s, nil
		}
		x |= uint64(b&0x7f) << s
		s += 7
	}
	return 0, errors.New("varint too long")
}

func EncodeVarint(w io.Writer, x int64) error {
	ux := uint64(x<<1) ^ uint64(x>>63)
	return EncodeUvarint(w, ux)
}

func DecodeVarint(r io.Reader) (int64, error) {
	ux, err := DecodeUvarint(r)
	if err != nil {
		return 0, err
	}
	x := int64(ux>>1) ^ -int64(ux&1)
	return x, nil
}
