/*
Copyright 2025 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package internal

import (
	"net/http"
	"testing"

	"k8s.io/apiserver/pkg/features"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
)

func TestNegotiateContentEncoding(t *testing.T) {
	scenarios := []struct {
		name                          string
		acceptEncoding                string
		apiResponseCompressionEnabled bool
		expectedEncoding              string
	}{
		{
			name:                          "no Accept-Encoding header",
			acceptEncoding:                "",
			apiResponseCompressionEnabled: true,
			expectedEncoding:              "",
		},
		{
			name:                          "gzip accepted, compression enabled",
			acceptEncoding:                "gzip",
			apiResponseCompressionEnabled: true,
			expectedEncoding:              "gzip",
		},
		{
			name:                          "gzip accepted, compression disabled",
			acceptEncoding:                "gzip",
			apiResponseCompressionEnabled: false,
			expectedEncoding:              "",
		},
		{
			name:                          "multiple encodings with gzip",
			acceptEncoding:                "deflate, gzip",
			apiResponseCompressionEnabled: true,
			expectedEncoding:              "gzip",
		},
		{
			name:                          "unsupported encoding only",
			acceptEncoding:                "deflate",
			apiResponseCompressionEnabled: true,
			expectedEncoding:              "",
		},
		{
			name:                          "gzip with whitespace",
			acceptEncoding:                " gzip ",
			apiResponseCompressionEnabled: true,
			expectedEncoding:              "gzip",
		},
	}

	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.APIResponseCompression, scenario.apiResponseCompressionEnabled)

			req, _ := http.NewRequest("GET", "/", nil)
			if scenario.acceptEncoding != "" {
				req.Header.Set("Accept-Encoding", scenario.acceptEncoding)
			}

			got := NegotiateContentEncoding(req)
			if got != scenario.expectedEncoding {
				t.Errorf("NegotiateContentEncoding returned: %q, want: %q", got, scenario.expectedEncoding)
			}
		})
	}
}
