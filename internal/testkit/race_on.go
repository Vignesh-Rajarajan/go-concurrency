//go:build race

package testkit

// RaceEnabled is true under `go test -race`. Tests that demonstrate a data race on purpose
// skip themselves then, because the race detector (correctly) fails them.
const RaceEnabled = true
