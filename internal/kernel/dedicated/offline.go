package dedicated

import (
	"encoding/hex"
	"net/url"
	"strconv"
	"strings"
)

func hexID(s string, size int) bool {
	if len(s) != size || strings.ToLower(s) != s || s == strings.Repeat("0", size) {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func (c config) v3() bool { return c.OfflineSS2022 || c.OfflineTenant != "" || c.OfflineSeconds != 0 }
func (c config) validV3() bool {
	u, err := url.Parse(c.SnapshotURL)
	return err == nil && hexID(c.OfflineTenant, 32) && hexID(c.SnapshotKey, 64) && c.OfflineSeconds >= 1 && c.OfflineSeconds <= 86400 &&
		c.ListenPort > 0 && c.UsageURL != "" && u.EscapedPath() == "/api/v1/dedicated-exit/snapshot/"+strconv.Itoa(c.NodeID)
}
