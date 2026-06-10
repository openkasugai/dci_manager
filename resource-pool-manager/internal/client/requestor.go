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
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	protocommon "resource-pool-manager/internal/protobuf/common"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// TODO: these definitions will be moved to Physical-infra package
const (
	PAPIResultAccepted int32 = 0
	PAPIResultSuccess  int32 = 1
	PAPIResultError    int32 = 2
)

// TODO: these will be defined in gRPC API package
const (
	PAPIErrorCodeInternal int32 = 13
)

const (
	PAPIDetailCodeCDIErrorV10        int32 = 71
	PAPIDetailCodeCDIErrorV11        int32 = 72
	PAPIDetailCodeNonCancelable      int32 = 53
	PAPIDetailCodeHTTPStatusNotFound int32 = 404
	PAPIDetailCodeVlanNotExist       int32 = 71
	PAPIDetailCodeVswVlanNotExist    int32 = 74
)

const (
	PAPIMachineStatusNew       = "New"
	PAPIMachineStatusReady     = "Ready"
	PAPIMachineStatusAllocated = "Allocated"
	PAPIMachineStatusDeploying = "Deploying"
	PAPIMachineStatusDeployed  = "Deployed"
	PAPIMachineStatusReleasing = "Releasing"
)

const (
	PAPIMachinePowerStateOn  = "on"
	PAPIMachinePowerStateOff = "off"
)

const (
	PAPIMachineReadyStatusReady = "Ready"
)

const (
	PAPIMachineStatusActivePowerOn    int = 13
	PAPIMachineStatusInactivePowerOff int = 15
)

const (
	PAPICdiResTypeCompute string = "compute" // Compute Server
	PAPICdiResTypeStorage string = "storage" // NVMe SSD
	PAPICdiResTypeGPU     string = "gpu"     // GPU
	PAPICdiResTypeNw      string = "network" // NIC
)

const (
	PAPICdiResStatusInGroupFreePool int = 3
)

const (
	PAPICdiResOpStatusOK   string = "0"  // for PG-CDI v1.0/v1.1
	PAPICdiResOpStatusExOK string = "00" // for PG-CDI v1.1E3
)

const (
	PAPICdiCardScalingOpAdd    string = "add"
	PAPICdiCardScalingOpRemove string = "remove"
)

const (
	PAPIVlanTypePort  string = "Port"
	PAPIVlanTypeTrunk string = "Trunk"
)

const (
	LogDataOmitted string = "<omitted>"
)

// papiReply is an interface that represents a generic Physical-infra API reply.
type papiReply interface {
	GetResult() protocommon.ResultCode
	GetErrorMessage() string
}

// papiReplyWithData is an interface that represents a Physical-infra API reply with response data.
type papiReplyWithData interface {
	papiReply
	GetData() string
}

// papiReplyWithSystemID is an interface that represents a Physical-infra API reply with a system ID.
type papiReplyWithSystemID interface {
	papiReply
	GetSystemId() string
}

// connect establishes a gRPC connection to specified server.
func connect[T any](serverName string, port int, newClientFunc func(grpc.ClientConnInterface) T,
	tlsEnabled bool) (*grpc.ClientConn, T, error) {
	var nilC T
	var opts []grpc.DialOption
	if tlsEnabled {
		creds, err := loadTLSCredentials(serverName)
		if err != nil {
			return nil, nilC, fmt.Errorf("failed to load TLS credentials: %w", err)
		}
		opts = append(opts, grpc.WithTransportCredentials(creds))
	} else {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	conn, err := grpc.NewClient(fmt.Sprintf("%s:%d", serverName, port), opts...)
	if err != nil {
		return nil, nilC, err
	}

	return conn, newClientFunc(conn), nil
}

func loadTLSCredentials(serverName string) (credentials.TransportCredentials, error) {
	var (
		certFile = "/tmp/grpc-client-tls/tls.crt"
		keyFile  = "/tmp/grpc-client-tls/tls.key"
		caFile   = "/tmp/grpc-client-tls/ca.crt"
	)

	// Load client certificate and key
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load client certificate and key: %w", err)
	}

	// Load CA certificate
	caCert, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("failed to read CA certificate: %w", err)
	}
	caCertPool := x509.NewCertPool()
	if !caCertPool.AppendCertsFromPEM(caCert) {
		return nil, errors.New("failed to append CA certificate to pool")
	}

	// Create TLS credentials
	config := &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      caCertPool,
		ServerName:   serverName,
		MinVersion:   tls.VersionTLS12,
	}
	return credentials.NewTLS(config), nil
}

// redactField redacts a writable field value for safe logging.
//
// For string and *string, it stores LogDataOmitted so redaction is visible in logs.
// For other types, it stores the zero value (e.g. nil for pointers/maps/slices,
// empty struct for struct fields).
func redactField(field reflect.Value) {
	if !field.IsValid() || !field.CanSet() {
		return
	}

	switch field.Kind() {
	case reflect.String:
		if field.String() != "" {
			field.SetString(LogDataOmitted)
		}
	case reflect.Pointer:
		if field.IsNil() {
			return
		}
		if field.Type().Elem().Kind() == reflect.String {
			redacted := reflect.New(field.Type().Elem())
			redacted.Elem().SetString(LogDataOmitted)
			field.Set(redacted)
			return
		}
		field.Set(reflect.Zero(field.Type()))
	default:
		field.Set(reflect.Zero(field.Type()))
	}
}

// redactProtoMessage returns a log-safe clone of message with sensitive fields redacted.
// Non-protobuf values are returned as-is.
func redactProtoMessage(message any) any {
	msg, ok := message.(proto.Message)
	if !ok {
		return message
	}

	cloned := proto.Clone(msg)

	val := reflect.ValueOf(cloned)
	if val.Kind() != reflect.Pointer || val.IsNil() {
		return cloned
	}
	elem := val.Elem()

	// Redact sensitive top-level fields when present.
	for _, name := range []string{"UserData", "IpmiPassword", "ExtraParameter"} {
		if f := elem.FieldByName(name); f.IsValid() {
			redactField(f)
		}
	}

	// Redact MaasInfo.ApiKey when present.
	if f := elem.FieldByName("MaasInfo"); f.IsValid() && f.Kind() == reflect.Pointer && !f.IsNil() {
		redactField(f.Elem().FieldByName("ApiKey"))
	}

	return cloned
}

// wrapRequest is a helper function to wrap gRPC requests and handle common error checking.
func wrapRequest[Req any, Reply papiReply](
	ctx context.Context,
	req *Req,
	fn func(context.Context, *Req, ...grpc.CallOption) (Reply, error),
) (Reply, error) {
	log := logf.FromContext(ctx)
	log.Info("Request to physical infra", "type", reflect.TypeOf(req), "value", redactProtoMessage(req))

	// make gRPC call
	reply, err := fn(ctx, req)
	log.Info("Reply from physical infra", "type", reflect.TypeOf(reply), "value", redactProtoMessage(reply), "error", err)
	var zero Reply // zero value of Reply type, used instead of nil
	if err != nil {
		return zero, fmt.Errorf("request failed: %w", err)
	}

	// reply must not be nil here
	if any(reply) == nil {
		return zero, errors.New("response is nil")
	}

	// get result in reply and check
	result := reply.GetResult()
	if int32(result) == PAPIResultError {
		// return error with error message
		return zero, NewPAPIError(int32(result), reply.GetErrorMessage())
	}
	return reply, nil
}

// requestWithoutRespData is a helper function to wrap gRPC requests that do not have response data.
func requestWithoutRespData[Req any, Reply papiReply](
	ctx context.Context,
	req *Req,
	fn func(context.Context, *Req, ...grpc.CallOption) (Reply, error),
) error {
	_, err := wrapRequest(ctx, req, fn)
	return err
}

// requestWithRespData is a helper function to wrap gRPC requests that return response data.
func requestWithRespData[Req any, Reply papiReplyWithData, RespData any](
	ctx context.Context,
	req *Req,
	fn func(context.Context, *Req, ...grpc.CallOption) (Reply, error),
) (*RespData, error) {
	reply, err := wrapRequest(ctx, req, fn)
	if err != nil {
		return nil, err
	}

	// Unmarshal response data in reply
	var data RespData
	err = json.Unmarshal([]byte(reply.GetData()), &data)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal response data: %w", err)
	}
	return &data, nil
}

// requestWithRespSystemID is a helper function to wrap gRPC requests that return a system ID.
func requestWithRespSystemID[Req any, Reply papiReplyWithSystemID](
	ctx context.Context,
	req *Req,
	fn func(context.Context, *Req, ...grpc.CallOption) (Reply, error),
) (string, error) {
	reply, err := wrapRequest(ctx, req, fn)
	if err != nil {
		return "", err
	}
	return reply.GetSystemId(), nil
}

// PAPIError represents an error returned by the Physical-infra API.
type PAPIError struct {
	Result       int32
	ErrorMessage protocommon.ErrorMessage
}

func (e *PAPIError) Error() string {
	return fmt.Sprintf("error from physical infra (Result: %d, ErrorCode: %d, DetailCode: %d, Message: %s)",
		e.Result, e.ErrorMessage.ErrorCode, e.ErrorMessage.DetailCode, e.ErrorMessage.Message)
}

func NewPAPIError(result int32, errorMessage string) *PAPIError {
	var data PAPIError
	err := protojson.Unmarshal([]byte(errorMessage), &data.ErrorMessage)
	if err != nil {
		return &PAPIError{
			Result: result,
			ErrorMessage: protocommon.ErrorMessage{
				Message: fmt.Sprintf("invalid error message format: %s", errorMessage),
			},
		}
	}
	data.Result = result
	return &data
}

func IsPAPIError(err error, errorCode, detailCode int32) bool {
	var papiErr *PAPIError
	if !errors.As(err, &papiErr) {
		return false
	}
	return papiErr.ErrorMessage.ErrorCode == errorCode && papiErr.ErrorMessage.DetailCode == detailCode
}

func IsPAPIErrorInternal(err error, detailCode int32) bool {
	return IsPAPIError(err, PAPIErrorCodeInternal, detailCode)
}
