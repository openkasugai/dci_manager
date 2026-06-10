// Copyright 2026 NTT, Inc.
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

package controller

import "fmt"

type DBError struct {
	Message string
	RawErr  error
}

func (e *DBError) Error() string {
	return fmt.Sprintf("%s: %v", e.Message, e.RawErr)
}

func (e *DBError) Unwrap() error {
	return e.RawErr
}

func NewDBError(rawErr error, message string) *DBError {
	return &DBError{
		Message: message,
		RawErr:  rawErr,
	}
}

func NewDBErrorf(rawErr error, format string, args ...any) *DBError {
	return &DBError{
		Message: fmt.Sprintf(format, args...),
		RawErr:  rawErr,
	}
}
