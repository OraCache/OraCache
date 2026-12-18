//go:build e2e && chaos

package e2e

import (
	"fmt"
	"regexp"
	"testing"

	"github.com/cucumber/godog"
)

const resilienceFeature = "features/resilience.feature"

type chaosStep struct {
	text string
	run  func()
}

// Keep each scenario in its own Go test so the runner can isolate Compose,
// cleanup and reports in a fresh process. Godog executes steps on the Go test
// goroutine with concurrency 1, so fixture helpers can use testing.T directly.
func runChaosScenario(t *testing.T, given, when, then chaosStep) {
	t.Helper()
	steps := []chaosStep{given, when, then}
	completed := 0
	suite := godog.TestSuite{
		Name: t.Name(),
		Options: &godog.Options{
			Paths:          []string{resilienceFeature},
			Tags:           "@" + t.Name(),
			Format:         "pretty",
			NoColors:       true,
			Strict:         true,
			Concurrency:    1,
			DefaultContext: t.Context(),
		},
		ScenarioInitializer: func(s *godog.ScenarioContext) {
			register := []func(interface{}, interface{}){s.Given, s.When, s.Then}
			for i, step := range steps {
				register[i]("^"+regexp.QuoteMeta(step.text)+"$", func() error {
					if completed != i {
						return fmt.Errorf("unexpected step order at %q", step.text)
					}
					t.Log(step.text)
					step.run()
					completed++
					return nil
				})
			}
		},
	}
	if status := suite.Run(); status != 0 || completed != len(steps) {
		t.Fatalf("Godog returned %d after completing %d/%d steps", status, completed, len(steps))
	}
}
