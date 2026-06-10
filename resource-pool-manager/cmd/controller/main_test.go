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

package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/go-logr/zerologr"
	"github.com/rs/zerolog"
	"go.uber.org/mock/gomock"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2/textlogger"
	"k8s.io/utils/ptr"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	cfg "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	rpmv1 "resource-pool-manager/api/v1"
	"resource-pool-manager/internal/mock"
	testdb "resource-pool-manager/test/db"
)

// arguments for backup of original global variables
var (
	origOsArgs                 = slices.Clone(os.Args)
	origNewManager             = ctrl.NewManager
	origGetConfigOrDie         = ctrl.GetConfigOrDie
	origNewControllerManagedBy = ctrl.NewControllerManagedBy
	origNewWebhookManagedBy    = ctrl.NewWebhookManagedBy
	origSetupSignalHandler     = ctrl.SetupSignalHandler
)

// configYamlFmt defines db section format of configMap
const configYamlDBFmt = `
db:
  host: %s
  port: %d
  dbname: %s
  username: %s
  secretRef:
    name: %s
    namespace: default
`

// configYamlDefaultFmt defines default section format of configMap
const configYamlDefaultFmt = `
default:
  location: dc1
  os:
    distribution: ubuntu
    version: "20.04"
  cdiGrpName: dci
  vm:
    cpuCore: 1
    cpuSpeed: 1
    memory: 1
    disk: 1
`

// configYamlInfrastructuresFmt defines infrastructures section format of configMap
const configYamlInfrastructuresFmt = `
infrastructures:
  - name: phy1
    maas:
      host: %s
      port: %d
    nw:
      host: %s
      port: %d
    cdi:
      host: %s
      port: %d
`

// configYamlFmt is a complete format of configMap with valid infrastructures
var configYamlFmt = configYamlDBFmt + configYamlDefaultFmt +
	fmt.Sprintf(configYamlInfrastructuresFmt, "maas-host", 50051, "nw-host", 50052, "cdi-host", 50053)

// configYamlInvalid is a complete format of configMap with invalid infrastructures
var configYamlInvalid = configYamlDBFmt + configYamlDefaultFmt + configYamlInfrastructuresFmt

const disableGRPCTLSArg = "--grpc-tls=false"

func buildArgs(extra ...string) []string {
	args := []string{os.Args[0]}
	args = append(args, extra...)
	return args
}

func buildArgsWithoutGRPCTLS(extra ...string) []string {
	args := buildArgs(extra...)
	args = append(args, disableGRPCTLSArg)
	return args
}

const configYamlDBWithSSLModeFmt = `
db:
  host: %s
  port: %d
  dbname: %s
  username: %s
  sslmode: %s
  secretRef:
    name: %s
    namespace: default
`

// TestResourcePoolManager_run is a white-box-test function using testing module
// Target function : run()
func TestResourcePoolManager_run(t *testing.T) {
	ctrl.SetLogger(textlogger.NewLogger(textlogger.NewConfig()))

	t.Log("Start TestResourcePoolManager_run")

	t.Log("Get free port for test database")
	portDB, err := getFreePort()
	if err != nil {
		t.Fatalf("failed to get free port: %v", err)
	}

	// setup variables for test cases
	var (
		hostDB              = "localhost"
		nameDB              = "postgres"
		userNameDB          = "postgres"
		passwordDB          = "valid-password"
		passwordDBInvalid   = "invalid-password"
		passwdSecretRefName = "db-password-secret"
		configYaml          = fmt.Sprintf(configYamlFmt, hostDB, portDB, nameDB, userNameDB, passwdSecretRefName)
		c                   = gomock.NewController(t)
		zl                  = zerolog.New(os.Stdout).With().Timestamp().Logger()
		logger              = zerologr.New(&zl)
	)
	defer func() {
		t.Log("Restore original global variables")
		os.Args = origOsArgs
		ctrl.GetConfigOrDie = origGetConfigOrDie
		ctrl.NewManager = origNewManager
		ctrl.NewControllerManagedBy = origNewControllerManagedBy
		ctrl.NewWebhookManagedBy = origNewWebhookManagedBy
		ctrl.SetupSignalHandler = origSetupSignalHandler

		t.Log("Finish gomock controller")
		c.Finish()
	}()

	t.Log("Setup test database")
	db, err := testdb.NewTestDB(&testdb.Option{
		UserName: userNameDB,
		Password: passwordDB,
		DBName:   nameDB,
		Port:     portDB,
	})
	if err != nil {
		t.Fatalf("Failed to setup test db: %v", err)
		return
	}
	defer func() {
		t.Log("Close test database")
		db.Close()
	}()

	t.Log("Generate dummy cert/key pair")
	pemDir, err := generateDummyCertKeyPair()
	if err != nil {
		t.Fatalf("failed to generate dummy cert/key pair: %v", err)
	}
	defer func() {
		t.Log("Remove dummy cert/key pair")
		os.RemoveAll(pemDir)
	}()

	// test cases
	tests := []struct {
		caseName        string // test case name
		caseDescription string // test case description
		expectedCode    int    // expected exit code from run()
		prepareFunc     func() // function to prepare for test case
		teardownFunc    func() // function to teardown after test case
	}{
		{
			"failure/invalidCertPath/certManager",
			"error happened in initializing webhook certificate watcher",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgs("--webhook-cert-path=dummy_path")
				// replace global variables
				os.Args = args
			},
			func() {},
		},
		{
			"failure/invalidCertPath/metrics",
			"error happened in initializing metrics certificate watcher",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgs("--metrics-cert-path=dummy_path")
				// replace global variables
				os.Args = args
			},
			func() {},
		},
		{
			"failure/ctrl.NewManager",
			"error happened in creating manager instance",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgs()
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(nil)
			},
			func() {},
		},
		{
			"failure/parseConfig/Get",
			"error happened in getting ConfigMap for parsing configuration",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgs()
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					Return(errors.New("mocked error in Get ConfigMap"))
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
			},
			func() {},
		},
		{
			"failure/parseConfig/Unmarshal",
			"error happened in unmarshaling ConfigMap for parsing configuration",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgs()
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(func(_ context.Context, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
						cm := obj.(*corev1.ConfigMap)
						cm.Data = map[string]string{
							"config.yaml": "invalid_yaml: [unclosed_sequence",
						}
						return nil
					})
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
			},
			func() {},
		},
		{
			"failure/connectDatabase/getSecretPassword/Get",
			"error happened in getting Secret for database password",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgs()
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(func(_ context.Context, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
						cm, ok1 := obj.(*corev1.ConfigMap)
						if ok1 {
							cm.Data = map[string]string{
								"config.yaml": configYaml,
							}
							return nil
						}
						_, ok2 := obj.(*corev1.Secret)
						if ok2 {
							return errors.New("mocked error in Get Secret")
						}
						return nil
					})
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
			},
			func() {},
		},
		{
			"failure/connectDatabase/getSecretPassword/Data",
			"error happened in getting data from Secret for database password",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgs()
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(func(_ context.Context, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
						cm, ok1 := obj.(*corev1.ConfigMap)
						if ok1 {
							cm.Data = map[string]string{
								"config.yaml": configYaml,
							}
							return nil
						}
						sec, ok2 := obj.(*corev1.Secret)
						if ok2 {
							sec.Data = map[string][]byte{
								// "password": []byte(""), // empty password to trigger error
							}
							return nil
						}
						return nil
					})
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
			},
			func() {},
		},
		{
			"failure/connectDatabase/Open",
			"error happened in opening gorm database connection",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgs()
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYaml, passwordDBInvalid))
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
			},
			func() {},
		},
		{
			"failure/clientConnect/Maas",
			"error happened in connecting Maas client",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgsWithoutGRPCTLS()
				// maasClient.Connect will return error when target address includes '%'
				configYamlInvalidInfra := fmt.Sprintf(configYamlInvalid, hostDB, portDB, nameDB, userNameDB, passwdSecretRefName,
					"maas-host%", 50051, "nw-host", 50052, "cdi-host", 50053)
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYamlInvalidInfra, passwordDB))
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
			},
			func() {},
		},
		{
			"failure/clientConnect/Network",
			"error happened in connecting Network client",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgsWithoutGRPCTLS()
				// nwClient.Connect will return error when target address includes '%'
				configYamlInvalidInfra := fmt.Sprintf(configYamlInvalid, hostDB, portDB, nameDB, userNameDB, passwdSecretRefName,
					"maas-host", 50051, "nw-host%", 50052, "cdi-host", 50053)
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYamlInvalidInfra, passwordDB))
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
			},
			func() {},
		},
		{
			"failure/clientConnect/CDI",
			"error happened in connecting CDI client",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgsWithoutGRPCTLS()
				// cdiClient.Connect will return error when target address includes '%'
				configYamlInvalidInfra := fmt.Sprintf(configYamlInvalid, hostDB, portDB, nameDB, userNameDB, passwdSecretRefName,
					"maas-host", 50051, "nw-host", 50052, "cdi-host%", 50053)
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYamlInvalidInfra, passwordDB))
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
			},
			func() {},
		},
		{
			"failure/database/notFound/Physical",
			"error happened in First() for Physical infra",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgsWithoutGRPCTLS()
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYaml, passwordDB))
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
			},
			func() {},
		},
		{
			"failure/SetupWithManager/LogicalServer",
			"error happened in SetupWithManager for LogicalServer",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgsWithoutGRPCTLS()
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYaml, passwordDB))
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(runtime.NewScheme())
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(cfg.Controller{})
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy([]int{1})
				// setup test database
				if err := db.SetupDB(testdb.TestDBTypeMain); err != nil {
					panic(err)
				}
			},
			func() {
				if err := db.DeleteDB(); err != nil {
					panic(err)
				}
			},
		},
		{
			"failure/SetupWithManager/TenantLogicalInfra",
			"error happened in SetupWithManager for TenantLogicalInfra",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgsWithoutGRPCTLS()
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYaml, passwordDB))
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(runtime.NewScheme())
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(cfg.Controller{})
				// setup test database
				if err := db.SetupDB(testdb.TestDBTypeMain); err != nil {
					panic(err)
				}
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy([]int{2})
			},
			func() {
				if err := db.DeleteDB(); err != nil {
					panic(err)
				}
			},
		},
		{
			"failure/SetupWithManager/LogicalServer-Webhook",
			"error happened in SetupWithManager for LogicalServer-Webhook",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgsWithoutGRPCTLS()
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYaml, passwordDB))
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(runtime.NewScheme())
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(cfg.Controller{})
				// setup test database
				if err := db.SetupDB(testdb.TestDBTypeMain); err != nil {
					panic(err)
				}
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy(nil)
				ctrl.NewWebhookManagedBy = newDummyNewWebhookManagedBy([]int{1})
				// setup environment variable
				_ = os.Setenv("ENABLE_WEBHOOKS", "true")
			},
			func() {
				if err := db.DeleteDB(); err != nil {
					panic(err)
				}
			},
		},
		{
			"failure/mgr.Add/Metrics",
			"error happened in mgr.Add for metrics",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgsWithoutGRPCTLS("--metrics-cert-path=" + pemDir)
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYaml, passwordDB))
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(nil)
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(cfg.Controller{})
				mgr.EXPECT().Add(gomock.Any()).AnyTimes().Return(errors.New("mocked error in mgr.Add"))
				// setup test database
				if err := db.SetupDB(testdb.TestDBTypeMain); err != nil {
					panic(err)
				}
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy(nil)
				ctrl.NewWebhookManagedBy = newDummyNewWebhookManagedBy(nil)
				// setup environment variable
				_ = os.Setenv("ENABLE_WEBHOOKS", "true")
			},
			func() {
				if err := db.DeleteDB(); err != nil {
					panic(err)
				}
			},
		},
		{
			"failure/mgr.Add/Webhook",
			"error happened in mgr.Add for webhook",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgsWithoutGRPCTLS("--webhook-cert-path=" + pemDir)
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYaml, passwordDB))
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(nil)
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(cfg.Controller{})
				mgr.EXPECT().Add(gomock.Any()).AnyTimes().Return(errors.New("mocked error in mgr.Add"))
				// setup test database
				if err := db.SetupDB(testdb.TestDBTypeMain); err != nil {
					panic(err)
				}
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy(nil)
				ctrl.NewWebhookManagedBy = newDummyNewWebhookManagedBy(nil)
				// setup environment variable
				_ = os.Setenv("ENABLE_WEBHOOKS", "true")
			},
			func() {
				if err := db.DeleteDB(); err != nil {
					panic(err)
				}
			},
		},
		{
			"failure/mgr.AddHealthzCheck",
			"error happened in mgr.AddHealthzCheck",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgsWithoutGRPCTLS()
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYaml, passwordDB))
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(nil)
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(cfg.Controller{})
				mgr.EXPECT().AddHealthzCheck(gomock.Any(), gomock.Any()).AnyTimes().Return(errors.New("mocked error in AddReadyzCheck"))
				// setup test database
				if err := db.SetupDB(testdb.TestDBTypeMain); err != nil {
					panic(err)
				}
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy(nil)
				ctrl.NewWebhookManagedBy = newDummyNewWebhookManagedBy(nil)
				// setup environment variable
				_ = os.Setenv("ENABLE_WEBHOOKS", "true")
			},
			func() {
				if err := db.DeleteDB(); err != nil {
					panic(err)
				}
			},
		},
		{
			"failure/mgr.AddReadyzCheck",
			"error happened in mgr.AddReadyzCheck",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgsWithoutGRPCTLS()
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYaml, passwordDB))
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(nil)
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(cfg.Controller{})
				mgr.EXPECT().AddHealthzCheck(gomock.Any(), gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().AddReadyzCheck(gomock.Any(), gomock.Any()).AnyTimes().Return(errors.New("mocked error in AddReadyzCheck"))
				// setup test database
				if err := db.SetupDB(testdb.TestDBTypeMain); err != nil {
					panic(err)
				}
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy(nil)
				ctrl.NewWebhookManagedBy = newDummyNewWebhookManagedBy(nil)
				// setup environment variable
				_ = os.Setenv("ENABLE_WEBHOOKS", "true")
			},
			func() {
				if err := db.DeleteDB(); err != nil {
					panic(err)
				}
			},
		},
		{
			"failure/mgr.Start",
			"error happened in mgr.Start",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgsWithoutGRPCTLS()
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYaml, passwordDB))
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(nil)
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(cfg.Controller{})
				mgr.EXPECT().AddHealthzCheck(gomock.Any(), gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().AddReadyzCheck(gomock.Any(), gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().Start(gomock.Any()).AnyTimes().Return(errors.New("mocked error in mgr.Start"))
				// setup test database
				if err := db.SetupDB(testdb.TestDBTypeMain); err != nil {
					panic(err)
				}
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy(nil)
				ctrl.NewWebhookManagedBy = newDummyNewWebhookManagedBy(nil)
				ctrl.SetupSignalHandler = newDummySetupSignalHandler()
				// setup environment variable
				_ = os.Setenv("ENABLE_WEBHOOKS", "true")
			},
			func() {
				if err := db.DeleteDB(); err != nil {
					panic(err)
				}
			},
		},
		{
			"success/disableWebhooks",
			"succeed to run with disabling webhooks",
			0,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgsWithoutGRPCTLS()
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYaml, passwordDB))
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(nil)
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(cfg.Controller{})
				mgr.EXPECT().Add(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().AddHealthzCheck(gomock.Any(), gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().AddReadyzCheck(gomock.Any(), gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().Start(gomock.Any()).AnyTimes().Return(nil)
				// setup test database
				if err := db.SetupDB(testdb.TestDBTypeMain); err != nil {
					panic(err)
				}
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy(nil)
				ctrl.NewWebhookManagedBy = newDummyNewWebhookManagedBy(nil)
				ctrl.SetupSignalHandler = newDummySetupSignalHandler()
				// setup environment variable
				_ = os.Setenv("ENABLE_WEBHOOKS", "false")
			},
			func() {
				if err := db.DeleteDB(); err != nil {
					panic(err)
				}
			},
		},
		{
			"success/enableWebhooks",
			"succeed to run with enabling webhooks",
			0,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgsWithoutGRPCTLS(
					"--webhook-cert-path="+pemDir,
					"--metrics-cert-path="+pemDir,
				)
				// create mock for client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYaml, passwordDB))
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(nil)
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(cfg.Controller{})
				mgr.EXPECT().Add(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().AddHealthzCheck(gomock.Any(), gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().AddReadyzCheck(gomock.Any(), gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().Start(gomock.Any()).AnyTimes().Return(nil)
				// setup test database
				if err := db.SetupDB(testdb.TestDBTypeMain); err != nil {
					panic(err)
				}
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy(nil)
				ctrl.NewWebhookManagedBy = newDummyNewWebhookManagedBy(nil)
				ctrl.SetupSignalHandler = newDummySetupSignalHandler()
				// setup environment variable
				_ = os.Setenv("ENABLE_WEBHOOKS", "true")
			},
			func() {
				if err := db.DeleteDB(); err != nil {
					panic(err)
				}
			},
		},
		{
			"failure/SetupWithManager/DeviceAlert",
			"error happened in SetupWithManager for DeviceAlert",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgsWithoutGRPCTLS()

				// Create mock client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYaml, passwordDB))

				// Create mock manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(runtime.NewScheme())
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(cfg.Controller{})

				// Setup test database
				if err := db.SetupDB(testdb.TestDBTypeMain); err != nil {
					panic(err)
				}

				// Replace globals
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)

				// Fail the 3rd controller setup call: DeviceAlert
				// 1st: LogicalServer, 2nd: TenantLogicalInfra, 3rd: DeviceAlert
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy([]int{3})

				// Keep webhooks disabled in this scenario
				_ = os.Setenv("ENABLE_WEBHOOKS", "false")
			},
			func() {
				if err := db.DeleteDB(); err != nil {
					panic(err)
				}
			},
		},
		{
			"failure/SetupWithManager/MachineAlert",
			"error happened in SetupWithManager for MachineAlert",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgsWithoutGRPCTLS()

				// Create mock client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYaml, passwordDB))

				// Create mock manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(runtime.NewScheme())
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(cfg.Controller{})

				// Setup test database
				if err := db.SetupDB(testdb.TestDBTypeMain); err != nil {
					panic(err)
				}

				// Replace globals
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)

				// Fail the 4th controller setup call: MachineAlert
				// 1st: LogicalServer, 2nd: TenantLogicalInfra, 3rd: DeviceAlert, 4th: MachineAlert
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy([]int{4})

				// Keep webhooks disabled in this scenario
				_ = os.Setenv("ENABLE_WEBHOOKS", "false")
			},
			func() {
				if err := db.DeleteDB(); err != nil {
					panic(err)
				}
			},
		},
		{
			"failure/connectDatabase/Open/SSLMode",
			"error happened in opening gorm database connection with explicit sslmode",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := buildArgs()

				configYamlWithSSLMode := fmt.Sprintf(
					configYamlDBWithSSLModeFmt,
					hostDB,
					portDB,
					nameDB,
					userNameDB,
					"invalid-sslmode",
					passwdSecretRefName,
				) + configYamlDefaultFmt +
					fmt.Sprintf(configYamlInfrastructuresFmt, "maas-host", 50051, "nw-host", 50052, "cdi-host", 50053)

				// Create mock client
				mockClient := mock.NewMockClient(c)
				mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(newMockClientHandler(configYamlWithSSLMode, passwordDB))

				// Create mock manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetAPIReader().AnyTimes().Return(mockClient)

				// Replace globals
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
			},
			func() {},
		},
	}

	for _, tt := range tests {
		t.Run(tt.caseName, func(t *testing.T) {
			t.Log(tt.caseDescription)
			// execute prepare function if exists
			if tt.prepareFunc != nil {
				tt.prepareFunc()
			}

			// call target function
			exitCode := run()

			if exitCode != tt.expectedCode {
				// unexpected exit code
				t.Errorf("got %d, but expected exit code %d", exitCode, tt.expectedCode)
			} else {
				// expected exit code
				t.Logf("got expected exit code %d", exitCode)
			}

			// execute teardown function
			tt.teardownFunc()
		})
	}
}

// generateDummyPemFile creates a temporary PEM file with given content
func generateDummyPemFile(fileName string, certPEM []byte) error {
	// create temporary file
	tmpFile, err := os.Create(fileName)
	if err != nil {
		return err
	}
	defer func() {
		_ = tmpFile.Close()
	}()

	// write certificate content to the file
	if _, err := tmpFile.Write(certPEM); err != nil {
		return err
	}
	return nil
}

// generateDummyCertKeyPair generates a dummy self-signed certificate and private key
// into temporary files. It returns the directory path containing the files.
func generateDummyCertKeyPair() (string, error) {
	// generate a dummy self-signed certificate and private key
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return "", err
	}

	// create a template for the certificate
	template := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			CommonName: "dummy",
		},
		NotBefore: time.Now(),
		NotAfter:  time.Now().Add(24 * time.Hour),
		KeyUsage:  x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
	}

	// create the self-signed certificate PEM data
	certBytes, err := x509.CreateCertificate(rand.Reader, &template, &template, &priv.PublicKey, priv)
	if err != nil {
		return "", err
	}
	certPEMData := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certBytes})

	// create the private key PEM data
	keyBytes, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		return "", err
	}
	keyPEMData := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyBytes})

	// create temporary directory to store cert and key files
	pemDir, err := os.MkdirTemp("/tmp", "dummycert-*")
	if err != nil {
		return "", err
	}
	certPEMPath := filepath.Join(pemDir, "tls.crt")
	keyPEMPath := filepath.Join(pemDir, "tls.key")

	// generate cert file
	err = generateDummyPemFile(certPEMPath, certPEMData)
	if err != nil {
		return "", err
	}

	// generate key file
	err = generateDummyPemFile(keyPEMPath, keyPEMData)
	if err != nil {
		return "", err
	}

	return pemDir, nil
}

// newDummyNewManager returns a dummy function to replace ctrl.NewManager
func newDummyNewManager(mgr manager.Manager) func(*rest.Config, manager.Options) (manager.Manager, error) {
	if mgr == nil {
		return func(_ *rest.Config, _ manager.Options) (manager.Manager, error) {
			return nil, errors.New("mocked error in ctrl.NewManager")
		}
	}
	return func(_ *rest.Config, _ manager.Options) (manager.Manager, error) {
		return mgr, nil
	}
}

// newDummyGetConfigOrDie returns a dummy function to replace ctrl.GetConfigOrDie
func newDummyGetConfigOrDie() func() *rest.Config {
	return func() *rest.Config {
		return &rest.Config{}
	}
}

// newDummyNewControllerManagedBy returns a dummy function to replace ctrl.NewControllerManagedBy
func newDummyNewControllerManagedBy(origCases []int) func(manager.Manager) *ctrl.Builder {
	var callCounter int
	return func(_ manager.Manager) *ctrl.Builder {
		callCounter++
		if slices.Contains(origCases, callCounter) {
			return &ctrl.Builder{}
		}
		m, _ := origNewManager(&rest.Config{}, ctrl.Options{
			Scheme: scheme,
			Controller: cfg.Controller{
				SkipNameValidation: ptr.To(true),
			},
		})
		return origNewControllerManagedBy(m).
			WithOptions(controller.Options{SkipNameValidation: ptr.To(true)})
	}
}

// newDummyNewWebhookManagedBy returns a dummy function to replace ctrl.NewWebhookManagedBy
func newDummyNewWebhookManagedBy(errorCalls []int) func(manager.Manager) *builder.WebhookBuilder {
	countCall := 0 // closure variable to count calls
	s := runtime.NewScheme()
	if err := rpmv1.AddToScheme(s); err != nil {
		panic(err)
	}
	errorScheme := runtime.NewScheme()
	return func(_ manager.Manager) *builder.WebhookBuilder {
		usingScheme := s
		countCall++
		if slices.Contains(errorCalls, countCall) {
			usingScheme = errorScheme
		}
		m, _ := origNewManager(&rest.Config{}, ctrl.Options{
			Scheme: usingScheme,
			Controller: cfg.Controller{
				SkipNameValidation: ptr.To(true),
			},
		})
		return origNewWebhookManagedBy(m)
	}
}

// newDummySetupSignalHandler returns a dummy function to replace ctrl.SetupSignalHandler
func newDummySetupSignalHandler() func() context.Context {
	return context.Background
}

// newMockClientHandler returns a function for mocking client.Get behavior
func newMockClientHandler(config, secret string) func(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return func(_ context.Context, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
		cm, ok1 := obj.(*corev1.ConfigMap)
		if ok1 {
			cm.Data = map[string]string{
				"config.yaml": config,
			}
			return nil
		}
		sec, ok2 := obj.(*corev1.Secret)
		if ok2 {
			sec.Data = map[string][]byte{
				"password": []byte(secret),
			}
			return nil
		}
		return nil
	}
}

// getFreePort finds and returns a free TCP port for testing purposes
func getFreePort() (int, error) {
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		return -1, fmt.Errorf("failed to listen at any port: %w", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	return port, nil
}

func TestResourcePoolManager_main_exit(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=TestResourcePoolManager_main_exit_helper")
	cmd.Env = append(os.Environ(), "GO_WANT_HELPER_PROCESS=1")

	err := cmd.Run()
	if err == nil {
		t.Fatalf("expected non-zero exit, but process succeeded")
	}

	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("expected ExitError, got: %v", err)
	}

	if exitErr.ExitCode() != 1 {
		t.Fatalf("expected exit code 1, got %d", exitErr.ExitCode())
	}
}

func TestResourcePoolManager_main_exit_helper(t *testing.T) {
	if os.Getenv("GO_WANT_HELPER_PROCESS") != "1" {
		t.Skip("skip helper in parent process")
	}

	flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
	os.Args = []string{os.Args[0], "--webhook-cert-path=dummy_path"}

	main()

	os.Exit(0)
}

func TestResourcePoolManager_run_disableHTTP2(t *testing.T) {
	origArgs := slices.Clone(os.Args)
	origGetConfig := ctrl.GetConfigOrDie
	origNewMgr := ctrl.NewManager
	defer func() {
		os.Args = origArgs
		ctrl.GetConfigOrDie = origGetConfig
		ctrl.NewManager = origNewMgr
	}()
	flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
	os.Args = buildArgsWithoutGRPCTLS("--enable-http2=false")
	ctrl.GetConfigOrDie = newDummyGetConfigOrDie()

	disableHTTP2Executed := false

	ctrl.NewManager = func(_ *rest.Config, opts manager.Options) (manager.Manager, error) {
		c := &tls.Config{
			NextProtos: []string{"h2", "http/1.1"},
		}
		for _, f := range opts.Metrics.TLSOpts {
			f(c)
		}
		disableHTTP2Executed = slices.Equal(c.NextProtos, []string{"http/1.1"})

		return nil, errors.New("stop after checking TLS opts")
	}

	code := run()

	if !disableHTTP2Executed {
		t.Fatalf("disableHTTP2 was not executed")
	}
	if code != 1 {
		t.Fatalf("got %d, want 1", code)
	}
}

func TestResourcePoolManager_run_webhookCertWatcher(t *testing.T) {
	origArgs := slices.Clone(os.Args)
	origGetConfig := ctrl.GetConfigOrDie
	origNewMgr := ctrl.NewManager
	defer func() {
		os.Args = origArgs
		ctrl.GetConfigOrDie = origGetConfig
		ctrl.NewManager = origNewMgr
	}()

	pemDir, err := generateDummyCertKeyPair()
	if err != nil {
		t.Fatalf("failed to generate cert: %v", err)
	}
	defer os.RemoveAll(pemDir)

	flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
	os.Args = buildArgsWithoutGRPCTLS("--webhook-cert-path=" + pemDir)
	ctrl.GetConfigOrDie = newDummyGetConfigOrDie()

	webhookGetCertificateSet := false

	ctrl.NewManager = func(_ *rest.Config, opts manager.Options) (manager.Manager, error) {
		// Extract concrete webhook server and execute TLS options manually.
		srv, ok := opts.WebhookServer.(*webhook.DefaultServer)
		if !ok {
			return nil, fmt.Errorf("unexpected webhook server type: %T", opts.WebhookServer)
		}

		cfg := &tls.Config{}
		for _, f := range srv.Options.TLSOpts {
			f(cfg)
		}

		// The target closure sets GetCertificate from webhookCertWatcher.
		webhookGetCertificateSet = cfg.GetCertificate != nil

		// Stop here because this test only validates TLS option wiring.
		return nil, errors.New("stop after checking webhook TLS opts")
	}

	code := run()

	if !webhookGetCertificateSet {
		t.Fatalf("webhook GetCertificate was not set")
	}
	if code != 1 {
		t.Fatalf("got %d, want 1", code)
	}
}

func TestResourcePoolManager_run_metricsCertWatcher(t *testing.T) {
	origArgs := slices.Clone(os.Args)
	origGetConfig := ctrl.GetConfigOrDie
	origNewMgr := ctrl.NewManager
	defer func() {
		os.Args = origArgs
		ctrl.GetConfigOrDie = origGetConfig
		ctrl.NewManager = origNewMgr
	}()

	pemDir, err := generateDummyCertKeyPair()
	if err != nil {
		t.Fatalf("failed to generate cert: %v", err)
	}
	defer os.RemoveAll(pemDir)

	flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
	os.Args = buildArgsWithoutGRPCTLS("--metrics-cert-path=" + pemDir)
	ctrl.GetConfigOrDie = newDummyGetConfigOrDie()

	metricsGetCertificateSet := false

	ctrl.NewManager = func(_ *rest.Config, opts manager.Options) (manager.Manager, error) {
		// Execute all metrics TLS options manually and verify GetCertificate wiring.
		cfg := &tls.Config{}
		for _, f := range opts.Metrics.TLSOpts {
			f(cfg)
		}
		metricsGetCertificateSet = cfg.GetCertificate != nil

		// Stop here because this test only validates TLS option wiring.
		return nil, errors.New("stop after checking metrics TLS opts")
	}

	code := run()

	if !metricsGetCertificateSet {
		t.Fatalf("metrics GetCertificate was not set")
	}
	if code != 1 {
		t.Fatalf("got %d, want 1", code)
	}
}
