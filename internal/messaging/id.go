package messaging

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"
)

func newID() string {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err == nil {
		return fmt.Sprintf("%d-%s", time.Now().UTC().UnixNano(), hex.EncodeToString(buf[:]))
	}
	return fmt.Sprintf("%d", time.Now().UTC().UnixNano())
}

