package failpointlint_test

import (
	"testing"

	"go.temporal.io/testx/failpointlint"
	"go.temporal.io/testx/parallelsuite"
	"golang.org/x/tools/go/analysis/analysistest"
)

type analyzerSuite struct {
	parallelsuite.Suite[*analyzerSuite]
}

func TestAnalyzer(t *testing.T) {
	parallelsuite.Run(t, &analyzerSuite{})
}

func (s *analyzerSuite) TestFixtures() {
	for _, pkg := range []string{
		"a",
		"hookkeys",
		// The failpoint package itself is exempt.
		"go.temporal.io/testx/failpoint",
		"go.temporal.io/testx/failpoint/inner",
		"go.temporal.io/testx/testhooks",
	} {
		s.Run(pkg, func(s *analyzerSuite) {
			analysistest.Run(s.T(), analysistest.TestData(), failpointlint.New(), pkg)
		})
	}
}
