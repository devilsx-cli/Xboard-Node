//go:build !linux

package service

import (
	"errors"
	"os"
	"time"
)

func ownerOnly(os.FileInfo) bool         { return false }
func lockState(string) (*os.File, error) { return nil, errors.New("offline requires Linux") }

func bootStamp() (string, time.Duration, error) { return "", 0, errors.New("offline requires Linux") }
