package kube

import (
	"strconv"
	"strings"
)

func ParseCPUMilli(value string) float64 {
	value = strings.TrimSpace(value)
	if strings.HasSuffix(value, "n") {
		v, _ := strconv.ParseFloat(strings.TrimSuffix(value, "n"), 64)
		return v / 1000000
	}
	if strings.HasSuffix(value, "u") {
		v, _ := strconv.ParseFloat(strings.TrimSuffix(value, "u"), 64)
		return v / 1000
	}
	if strings.HasSuffix(value, "m") {
		v, _ := strconv.ParseFloat(strings.TrimSuffix(value, "m"), 64)
		return v
	}
	v, _ := strconv.ParseFloat(value, 64)
	return v * 1000
}

func ParseMemoryBytes(value string) uint64 {
	value = strings.TrimSpace(value)
	multipliers := map[string]float64{
		"Ki": 1024,
		"Mi": 1024 * 1024,
		"Gi": 1024 * 1024 * 1024,
		"Ti": 1024 * 1024 * 1024 * 1024,
		"Pi": 1024 * 1024 * 1024 * 1024 * 1024,
		"Ei": 1024 * 1024 * 1024 * 1024 * 1024 * 1024,
		"k":  1000,
		"M":  1000 * 1000,
		"G":  1000 * 1000 * 1000,
		"T":  1000 * 1000 * 1000 * 1000,
		"P":  1000 * 1000 * 1000 * 1000 * 1000,
		"E":  1000 * 1000 * 1000 * 1000 * 1000 * 1000,
	}
	bestLen := 0
	var bestMultiplier float64
	for suffix, multiplier := range multipliers {
		if strings.HasSuffix(value, suffix) && len(suffix) > bestLen {
			bestLen = len(suffix)
			bestMultiplier = multiplier
		}
	}
	if bestLen > 0 {
		v, _ := strconv.ParseFloat(value[:len(value)-bestLen], 64)
		return uint64(v * bestMultiplier)
	}
	v, _ := strconv.ParseFloat(value, 64)
	return uint64(v)
}
