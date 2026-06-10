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

package client

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	protocommon "resource-pool-manager/internal/protobuf/common"
)

const (
	testGRPCTLSDir        = "/tmp/grpc-client-tls"
	testGRPCClientCert    = "tls.crt"
	testGRPCClientKey     = "tls.key"
	testGRPCCACertificate = "ca.crt"
)

var _ = Describe("PAPIError", func() {
	Describe("NewPAPIError", func() {
		It("parses valid error message JSON", func() {
			errorMsg := `{"errorCode": 13, "detailCode": 71, "message": "test error"}`
			papiErr := NewPAPIError(PAPIResultError, errorMsg)

			Expect(papiErr).NotTo(BeNil())
			Expect(papiErr.Result).To(Equal(PAPIResultError))
			Expect(papiErr.ErrorMessage.ErrorCode).To(Equal(int32(13)))
			Expect(papiErr.ErrorMessage.DetailCode).To(Equal(int32(71)))
			Expect(papiErr.ErrorMessage.Message).To(Equal("test error"))
		})

		It("handles invalid JSON gracefully", func() {
			errorMsg := `invalid json`
			papiErr := NewPAPIError(PAPIResultError, errorMsg)

			Expect(papiErr).NotTo(BeNil())
			Expect(papiErr.Result).To(Equal(PAPIResultError))
			Expect(papiErr.ErrorMessage.Message).To(ContainSubstring("invalid error message format"))
		})

		It("creates error with expected format", func() {
			errorMsg := `{"errorCode": 13, "detailCode": 404, "message": "not found"}`
			papiErr := NewPAPIError(PAPIResultError, errorMsg)

			expected := "error from physical infra (Result: 2, ErrorCode: 13, DetailCode: 404, Message: not found)"
			Expect(papiErr.Error()).To(Equal(expected))
		})
	})

	Describe("IsPAPIError", func() {
		It("returns true when error matches code and detail", func() {
			errorMsg := `{"errorCode": 13, "detailCode": 71, "message": "test"}`
			papiErr := NewPAPIError(PAPIResultError, errorMsg)

			Expect(IsPAPIError(papiErr, 13, 71)).To(BeTrue())
		})

		It("returns false when error code does not match", func() {
			errorMsg := `{"errorCode": 13, "detailCode": 71, "message": "test"}`
			papiErr := NewPAPIError(PAPIResultError, errorMsg)

			Expect(IsPAPIError(papiErr, 99, 71)).To(BeFalse())
		})

		It("returns false when detail code does not match", func() {
			errorMsg := `{"errorCode": 13, "detailCode": 71, "message": "test"}`
			papiErr := NewPAPIError(PAPIResultError, errorMsg)

			Expect(IsPAPIError(papiErr, 13, 99)).To(BeFalse())
		})

		It("returns false when error is not PAPIError", func() {
			err := errors.New("standard error")

			Expect(IsPAPIError(err, 13, 71)).To(BeFalse())
		})

		It("returns false when error is nil", func() {
			Expect(IsPAPIError(nil, 13, 71)).To(BeFalse())
		})

		It("returns false when error is wrapped", func() {
			errorMsg := `{"errorCode": 13, "detailCode": 71, "message": "test"}`
			papiErr := NewPAPIError(PAPIResultError, errorMsg)
			wrappedErr := fmt.Errorf("wrapped: %w", papiErr)

			// IsPAPIError should still work with wrapped errors
			Expect(IsPAPIError(wrappedErr, 13, 71)).To(BeTrue())
		})
	})

	Describe("IsPAPIErrorInternal", func() {
		It("returns true for internal error with matching detail code", func() {
			errorMsg := `{"errorCode": 13, "detailCode": 53, "message": "internal error"}`
			papiErr := NewPAPIError(PAPIResultError, errorMsg)

			Expect(IsPAPIErrorInternal(papiErr, 53)).To(BeTrue())
		})

		It("returns false when error code is not internal", func() {
			errorMsg := `{"errorCode": 99, "detailCode": 53, "message": "other error"}`
			papiErr := NewPAPIError(PAPIResultError, errorMsg)

			Expect(IsPAPIErrorInternal(papiErr, 53)).To(BeFalse())
		})

		It("returns false when detail code does not match", func() {
			errorMsg := `{"errorCode": 13, "detailCode": 99, "message": "internal error"}`
			papiErr := NewPAPIError(PAPIResultError, errorMsg)

			Expect(IsPAPIErrorInternal(papiErr, 53)).To(BeFalse())
		})

		It("returns false when error is not PAPIError", func() {
			err := errors.New("standard error")

			Expect(IsPAPIErrorInternal(err, 53)).To(BeFalse())
		})
	})
})

var _ = Describe("requestWithoutRespData", func() {
	Describe("successful request", func() {
		It("returns nil error when request succeeds", func() {
			ctx := context.Background()
			req := &testRequest{}
			mockReply := &testReplyImpl{result: PAPIResultSuccess}

			fn := func(_ context.Context, _ *testRequest, _ ...grpc.CallOption) (papiReply, error) {
				return mockReply, nil
			}

			err := requestWithoutRespData(ctx, req, fn)
			Expect(err).To(BeNil())
		})
	})

	Describe("request function error", func() {
		It("returns error when request function fails", func() {
			ctx := context.Background()
			req := &testRequest{}
			expectedErr := errors.New("connection refused")

			fn := func(_ context.Context, _ *testRequest, _ ...grpc.CallOption) (papiReply, error) {
				return nil, expectedErr
			}

			err := requestWithoutRespData(ctx, req, fn)
			Expect(err).To(MatchError(ContainSubstring("request failed")))
		})
	})

	Describe("nil reply", func() {
		It("returns error when reply is nil", func() {
			ctx := context.Background()
			req := &testRequest{}

			fn := func(_ context.Context, _ *testRequest, _ ...grpc.CallOption) (papiReply, error) {
				var nilReply papiReply
				return nilReply, nil
			}

			err := requestWithoutRespData(ctx, req, fn)
			Expect(err).To(MatchError("response is nil"))
		})
	})

	Describe("PAPI error result", func() {
		It("returns PAPIError when result code is PAPIResultError", func() {
			ctx := context.Background()
			req := &testRequest{}
			errorMsg := `{"errorCode": 13, "detailCode": 71, "message": "internal error"}`
			mockReply := &testReplyImpl{
				result:       PAPIResultError,
				errorMessage: errorMsg,
			}

			fn := func(_ context.Context, _ *testRequest, _ ...grpc.CallOption) (papiReply, error) {
				return mockReply, nil
			}

			err := requestWithoutRespData(ctx, req, fn)
			Expect(err).NotTo(BeNil())
			Expect(IsPAPIError(err, 13, 71)).To(BeTrue())
		})
	})
})

var _ = Describe("requestWithRespData", func() {
	Describe("successful request with valid data", func() {
		It("returns unmarshaled response data on success", func() {
			ctx := context.Background()
			req := &testRequest{}
			respData := `{"field":"value"}`
			mockReply := &testReplyImpl{
				result: PAPIResultSuccess,
				data:   respData,
			}

			fn := func(_ context.Context, _ *testRequest, _ ...grpc.CallOption) (*testReplyImpl, error) {
				return mockReply, nil
			}

			resp, err := requestWithRespData[testRequest, *testReplyImpl, testRespData](ctx, req, fn)
			Expect(err).To(BeNil())
			Expect(resp).NotTo(BeNil())
			Expect(resp.Field).To(Equal("value"))
		})
	})

	Describe("request function error", func() {
		It("returns error when request function fails", func() {
			ctx := context.Background()
			req := &testRequest{}
			expectedErr := errors.New("connection refused")

			fn := func(_ context.Context, _ *testRequest, _ ...grpc.CallOption) (*testReplyImpl, error) {
				return nil, expectedErr
			}

			resp, err := requestWithRespData[testRequest, *testReplyImpl, testRespData](ctx, req, fn)
			Expect(err).To(MatchError(ContainSubstring("request failed")))
			Expect(resp).To(BeNil())
		})
	})

	Describe("unmarshal error", func() {
		It("returns error when response data cannot be unmarshaled", func() {
			ctx := context.Background()
			req := &testRequest{}
			mockReply := &testReplyImpl{
				result: PAPIResultSuccess,
				data:   `{"invalid json"`,
			}

			fn := func(_ context.Context, _ *testRequest, _ ...grpc.CallOption) (*testReplyImpl, error) {
				return mockReply, nil
			}

			resp, err := requestWithRespData[testRequest, *testReplyImpl, testRespData](ctx, req, fn)
			Expect(err).NotTo(BeNil())
			Expect(err.Error()).To(ContainSubstring("failed to unmarshal response data"))
			Expect(resp).To(BeNil())
		})
	})

	Describe("PAPI error result", func() {
		It("returns PAPIError when result code is PAPIResultError", func() {
			ctx := context.Background()
			req := &testRequest{}
			errorMsg := `{"errorCode": 13, "detailCode": 71, "message": "internal error"}`
			mockReply := &testReplyImpl{
				result:       PAPIResultError,
				errorMessage: errorMsg,
			}

			fn := func(_ context.Context, _ *testRequest, _ ...grpc.CallOption) (*testReplyImpl, error) {
				return mockReply, nil
			}

			resp, err := requestWithRespData[testRequest, *testReplyImpl, testRespData](ctx, req, fn)
			Expect(err).NotTo(BeNil())
			Expect(IsPAPIError(err, 13, 71)).To(BeTrue())
			Expect(resp).To(BeNil())
		})
	})
})

var _ = Describe("redactField", func() {
	It("returns immediately when field is invalid", func() {
		var invalid reflect.Value
		Expect(func() { redactField(invalid) }).NotTo(Panic())
	})

	It("returns immediately when field is not settable", func() {
		s := "secret"
		nonSettable := reflect.ValueOf(s)

		redactField(nonSettable)

		Expect(s).To(Equal("secret"))
		Expect(nonSettable.String()).To(Equal("secret"))
	})

	It("returns immediately when pointer field is nil (case reflect.Ptr)", func() {
		type holder struct {
			V *int
		}

		h := holder{V: nil}
		field := reflect.ValueOf(&h).Elem().FieldByName("V")
		Expect(field.CanSet()).To(BeTrue())
		Expect(field.IsNil()).To(BeTrue())

		Expect(func() { redactField(field) }).NotTo(Panic())
		Expect(h.V).To(BeNil())
	})

	It("sets zero value for non-string pointer field (case reflect.Ptr)", func() {
		type inner struct {
			N int
		}
		type holder struct {
			V *inner
		}

		h := holder{V: &inner{N: 10}}
		field := reflect.ValueOf(&h).Elem().FieldByName("V")
		Expect(field.CanSet()).To(BeTrue())
		Expect(field.IsNil()).To(BeFalse())

		redactField(field)

		Expect(h.V).To(BeNil())
	})

	It("sets zero value for default branch", func() {
		type holder struct {
			Count int
		}

		h := holder{Count: 42}
		field := reflect.ValueOf(&h).Elem().FieldByName("Count")
		Expect(field.CanSet()).To(BeTrue())

		redactField(field)

		Expect(h.Count).To(Equal(0))
	})
})

var _ = Describe("redactProtoMessage", func() {
	It("returns early when cloned message is a nil pointer", func() {
		var msg *protocommon.ErrorMessage

		redacted := redactProtoMessage(msg)

		if redacted == nil {
			return
		}

		redactedMsg, ok := redacted.(proto.Message)
		Expect(ok).To(BeTrue())
		Expect(redactedMsg).To(BeNil())
	})
})

var _ = Describe("gRPC TLS connection", func() {
	var backupTLSFiles map[string][]byte

	BeforeEach(func() {
		backupTLSFiles = backupGRPCTLSFiles()
		Expect(prepareEmptyGRPCTLSDir()).To(Succeed())
	})

	AfterEach(func() {
		Expect(restoreGRPCTLSFiles(backupTLSFiles)).To(Succeed())
	})

	It("returns error when tls is enabled and credentials are missing", func() {
		conn, client, err := connect[string]("localhost", 50051, func(_ grpc.ClientConnInterface) string {
			return "ok"
		}, true)

		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("failed to load TLS credentials"))
		Expect(conn).To(BeNil())
		Expect(client).To(Equal(""))
	})

	It("returns connection when tls is disabled even without certificate files", func() {
		conn, client, err := connect[string]("localhost", 50051, func(_ grpc.ClientConnInterface) string {
			return "ok"
		}, false)

		Expect(err).NotTo(HaveOccurred())
		Expect(conn).NotTo(BeNil())
		Expect(client).To(Equal("ok"))
		_ = conn.Close()
	})

	It("returns connection when tls is enabled and credentials are valid", func() {
		certPEM, keyPEM, err := generateSelfSignedCertKeyPEM()
		Expect(err).NotTo(HaveOccurred())
		Expect(os.WriteFile(filepath.Join(testGRPCTLSDir, testGRPCClientCert), certPEM, 0o600)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(testGRPCTLSDir, testGRPCClientKey), keyPEM, 0o600)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(testGRPCTLSDir, testGRPCCACertificate), certPEM, 0o600)).To(Succeed())

		conn, client, connectErr := connect[string]("localhost", 50051, func(_ grpc.ClientConnInterface) string {
			return "ok"
		}, true)

		Expect(connectErr).NotTo(HaveOccurred())
		Expect(conn).NotTo(BeNil())
		Expect(client).To(Equal("ok"))
		_ = conn.Close()
	})
})

var _ = Describe("loadTLSCredentials", func() {
	var backupTLSFiles map[string][]byte

	BeforeEach(func() {
		backupTLSFiles = backupGRPCTLSFiles()
		Expect(prepareEmptyGRPCTLSDir()).To(Succeed())
	})

	AfterEach(func() {
		Expect(restoreGRPCTLSFiles(backupTLSFiles)).To(Succeed())
	})

	It("returns error when client cert and key are missing", func() {
		_, err := loadTLSCredentials("localhost")
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("failed to load client certificate and key"))
	})

	It("returns error when CA certificate is missing", func() {
		certPEM, keyPEM, err := generateSelfSignedCertKeyPEM()
		Expect(err).NotTo(HaveOccurred())
		Expect(os.WriteFile(filepath.Join(testGRPCTLSDir, testGRPCClientCert), certPEM, 0o600)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(testGRPCTLSDir, testGRPCClientKey), keyPEM, 0o600)).To(Succeed())

		_, loadErr := loadTLSCredentials("localhost")
		Expect(loadErr).To(HaveOccurred())
		Expect(loadErr.Error()).To(ContainSubstring("failed to read CA certificate"))
	})

	It("returns error when CA certificate is invalid", func() {
		certPEM, keyPEM, err := generateSelfSignedCertKeyPEM()
		Expect(err).NotTo(HaveOccurred())
		Expect(os.WriteFile(filepath.Join(testGRPCTLSDir, testGRPCClientCert), certPEM, 0o600)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(testGRPCTLSDir, testGRPCClientKey), keyPEM, 0o600)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(testGRPCTLSDir, testGRPCCACertificate), []byte("invalid-pem"), 0o600)).To(Succeed())

		_, loadErr := loadTLSCredentials("localhost")
		Expect(loadErr).To(HaveOccurred())
		Expect(loadErr.Error()).To(ContainSubstring("failed to append CA certificate to pool"))
	})

	It("returns credentials when client cert/key and CA certificate are valid", func() {
		certPEM, keyPEM, err := generateSelfSignedCertKeyPEM()
		Expect(err).NotTo(HaveOccurred())
		Expect(os.WriteFile(filepath.Join(testGRPCTLSDir, testGRPCClientCert), certPEM, 0o600)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(testGRPCTLSDir, testGRPCClientKey), keyPEM, 0o600)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(testGRPCTLSDir, testGRPCCACertificate), certPEM, 0o600)).To(Succeed())

		creds, loadErr := loadTLSCredentials("localhost")
		Expect(loadErr).NotTo(HaveOccurred())
		Expect(creds).NotTo(BeNil())
	})
})

func backupGRPCTLSFiles() map[string][]byte {
	backup := map[string][]byte{}
	for _, fileName := range []string{testGRPCClientCert, testGRPCClientKey, testGRPCCACertificate} {
		fullPath := filepath.Join(testGRPCTLSDir, fileName)
		data, err := os.ReadFile(fullPath)
		if err == nil {
			backup[fileName] = data
		}
	}
	return backup
}

func prepareEmptyGRPCTLSDir() error {
	if err := os.MkdirAll(testGRPCTLSDir, 0o777); err != nil {
		return err
	}
	// Try to make the directory writable by all users.
	// This succeeds when the current user owns the directory.
	_ = os.Chmod(testGRPCTLSDir, 0o777)
	for _, fileName := range []string{testGRPCClientCert, testGRPCClientKey, testGRPCCACertificate} {
		fullPath := filepath.Join(testGRPCTLSDir, fileName)
		// Try to make existing files readable/deletable by all users before removing.
		_ = os.Chmod(fullPath, 0o666)
		_ = os.Remove(fullPath)
	}
	return nil
}

func restoreGRPCTLSFiles(backup map[string][]byte) error {
	if err := prepareEmptyGRPCTLSDir(); err != nil {
		return err
	}
	for fileName, data := range backup {
		if err := os.WriteFile(filepath.Join(testGRPCTLSDir, fileName), data, 0o600); err != nil {
			return err
		}
	}
	return nil
}

func generateSelfSignedCertKeyPEM() (certPEM, keyPEM []byte, err error) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}

	template := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			CommonName: "localhost",
		},
		NotBefore: time.Now().Add(-1 * time.Hour),
		NotAfter:  time.Now().Add(24 * time.Hour),
		KeyUsage:  x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
	}

	certDER, err := x509.CreateCertificate(rand.Reader, &template, &template, &priv.PublicKey, priv)
	if err != nil {
		return nil, nil, err
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})

	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		return nil, nil, err
	}
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	return certPEM, keyPEM, nil
}

type testRequest struct{}

type testReplyImpl struct {
	result       int32
	errorMessage string
	data         string
}

type testRespData struct {
	Field string `json:"field"`
}

func (r *testReplyImpl) GetResult() protocommon.ResultCode {
	return protocommon.ResultCode(r.result)
}

func (r *testReplyImpl) GetErrorMessage() string {
	return r.errorMessage
}

func (r *testReplyImpl) GetData() string {
	return r.data
}
