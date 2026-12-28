package model

import "encoding/base64"

// SS2022UserKey preserves the panel's fixed-width UUID byte representation.
func SS2022UserKey(id string, size int) string {
	if size != 16 && size != 32 {
		raw := make([]byte, size)
		copy(raw, id)
		return base64.StdEncoding.EncodeToString(raw)
	}
	var raw [32]byte
	var dst [44]byte
	copy(raw[:size], id)
	n := base64.StdEncoding.EncodedLen(size)
	base64.StdEncoding.Encode(dst[:n], raw[:size])
	return string(dst[:n])
}
