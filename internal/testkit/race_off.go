//go:build !race

package testkit

// RaceEnabled is true under `go test -race`.
const RaceEnabled = false
