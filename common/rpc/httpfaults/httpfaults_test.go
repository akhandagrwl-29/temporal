package httpfaults_test

import (
	"errors"
	"net/http"
	"testing"

	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/rpc/httpfaults"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type wrapSuite struct {
	parallelsuite.Suite[*wrapSuite]
}

func TestWrapSuite(t *testing.T) {
	parallelsuite.Run(t, &wrapSuite{})
}

func (s *wrapSuite) request(method, path string) *http.Request {
	s.T().Helper()
	req, err := http.NewRequestWithContext(s.Context(), method, "http://example.com"+path, nil)
	s.NoError(err)
	return req
}

func (s *wrapSuite) TestRuleScopedByNamespaceAndMethod() {
	for _, key := range []failpoint.FaultKey{httpfaults.Request, httpfaults.Response} {
		s.Run(key.Name(), func(s *wrapSuite) {
			registry := failpoint.NewRegistry()
			injectedErr := errors.New("injected")
			s.NoError(registry.SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{{
				Key:                   failpoint.KeyPattern(key.Name()),
				ActivationProbability: 1,
				Scope:                 failpointscope.NamespaceID.Matches("target").And(failpointscope.RPCMethod.Matches("POST /a%2Fb/c")),
				Errors:                []failpoint.ErrorChoice{{Err: injectedErr, Probability: 1}},
			}}}))
			original := &http.Response{StatusCode: http.StatusOK}
			next := func(*http.Request) (*http.Response, error) { return original, nil }
			wrapper := httpfaults.NewWrapper(registry)

			for _, tc := range []struct {
				name, namespace, method, path string
				want                          error
			}{
				{name: "matching scope", namespace: "target", method: http.MethodPost, path: "/a%2Fb/c", want: injectedErr},
				{name: "another namespace", namespace: "other", method: http.MethodPost, path: "/a%2Fb/c"},
				{name: "another escaped path", namespace: "target", method: http.MethodPost, path: "/a/b%2Fc"},
				{name: "another method", namespace: "target", method: http.MethodGet, path: "/a%2Fb/c"},
			} {
				s.Run(tc.name, func(s *wrapSuite) {
					resp, err := wrapper.Wrap(namespace.ID(tc.namespace), next)(s.request(tc.method, tc.path))
					s.ErrorIs(err, tc.want)
					if tc.want == nil {
						s.Same(original, resp)
					}
				})
			}
		})
	}
}
