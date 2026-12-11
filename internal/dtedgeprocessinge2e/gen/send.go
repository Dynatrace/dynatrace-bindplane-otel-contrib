// Copyright Dynatrace LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gen

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
)

// ContentType is the media type of a BIRB request body.
const ContentType = "application/nobex+bulk+irb"

// checksumHeader tells the receiver which trailing checksum to verify and strip.
const checksumHeader = "Dt-Checksum-Appended"

// Post sends body to url the way the receiver expects a BIRB upload: a POST
// with the BIRB content type and, when checksum is not none, the header naming
// the appended checksum. It returns the response status code; the response
// body is drained and discarded.
func Post(ctx context.Context, client *http.Client, url string, body []byte, checksum birb.ChecksumType) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", ContentType)
	if checksum != birb.ChecksumNone {
		req.Header.Set(checksumHeader, checksum.Identifier())
	}

	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}
