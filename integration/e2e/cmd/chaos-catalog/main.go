package main

import (
	"fmt"
	"os"
	"regexp"
	"slices"

	"github.com/cucumber/godog"
	messages "github.com/cucumber/messages/go/v34"
)

func main() {
	if err := listScenarios(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
}

// Use Godog's parsed scenarios so selection and execution share a dialect,
// parser and tag syntax.
func listScenarios() error {
	suite := godog.TestSuite{Options: &godog.Options{Paths: []string{"features/resilience.feature"}}}
	features, err := suite.RetrieveFeatures()
	if err != nil {
		return err
	}
	if len(features) != 1 || len(features[0].Pickles) == 0 || features[0].GherkinDocument.Feature.Language != "ru" {
		return fmt.Errorf("expected a Russian resilience feature with scenarios")
	}
	stepTypes := []messages.PickleStepType{messages.PickleStepType_CONTEXT, messages.PickleStepType_ACTION, messages.PickleStepType_OUTCOME}
	idTag := regexp.MustCompile(`^@TestChaos[A-Za-z0-9]+$`)
	seen := map[string]bool{}
	for _, scenario := range features[0].Pickles {
		var types []messages.PickleStepType
		for _, step := range scenario.Steps {
			types = append(types, step.Type)
		}
		if !slices.Equal(types, stepTypes) {
			return fmt.Errorf("scenario %q needs a Дано, Когда and Тогда step", scenario.Name)
		}
		var id string
		group := "full"
		for _, tag := range scenario.Tags {
			switch {
			case tag.Name == "@pr":
				group = "pr"
			case idTag.MatchString(tag.Name) && id == "":
				id = tag.Name[1:]
			default:
				return fmt.Errorf("unexpected tag %q on scenario %q", tag.Name, scenario.Name)
			}
		}
		if id == "" || seen[id] {
			return fmt.Errorf("scenario %q needs a unique @TestChaos tag", scenario.Name)
		}
		seen[id] = true
		fmt.Println(id, group)
	}
	return nil
}
