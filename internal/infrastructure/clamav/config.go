package clamav

import "github.com/sukanemoero/booeluo-backend/internal/core/config"

// OptionsFromConfig maps security.clamav.
func OptionsFromConfig(s config.SecurityConfig) Options {
	return Options{Network: s.ClamAV.Network, Address: s.ClamAV.Address, ConnectTimeout: s.ClamAV.ConnectTimeout,
		ScanTimeout: s.ClamAV.ScanTimeout, MaxBytes: s.ClamAV.StreamMaxBytes}
}
