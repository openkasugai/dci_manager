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
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"flag"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/go-logr/zerologr"
	"github.com/rs/zerolog"
	"go.uber.org/mock/gomock"

	"k8s.io/client-go/rest"
	"k8s.io/klog/v2/textlogger"
	"k8s.io/utils/ptr"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"cluster-api-provider-dci/pkg/mock"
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

// TestClusterAPIProviderDCI_run is a white-box-test function using testing module
// Target function : run()
func TestClusterAPIProviderDCI_run(t *testing.T) {
	ctrl.SetLogger(textlogger.NewLogger(textlogger.NewConfig()))

	t.Log("Start TestClusterAPIProviderDCI_run")

	// setup variables for test cases
	var (
		c      = gomock.NewController(t)
		zl     = zerolog.New(os.Stdout).With().Timestamp().Logger()
		logger = zerologr.New(&zl)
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
	}{
		{
			"failure/invalidCertPath/certManager",
			"error happened in initializing webhook certificate watcher",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := []string{
					os.Args[0],
					"--webhook-cert-path=dummy_path",
				}
				// replace global variables
				os.Args = args
			},
		},
		{
			"failure/invalidCertPath/metrics",
			"error happened in initializing metrics certificate watcher",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := []string{
					os.Args[0],
					"--metrics-cert-path=dummy_path",
				}
				// replace global variables
				os.Args = args
			},
		},
		{
			"failure/ctrl.NewManager",
			"error happened in creating manager instance",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := []string{
					os.Args[0],
				}
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(nil)
			},
		},
		{
			"failure/client.New",
			"error happened in creating client instance",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := []string{
					os.Args[0],
				}
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetConfig().AnyTimes().Return(nil)
				mgr.EXPECT().GetHTTPClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetCache().AnyTimes().Return(nil)
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
			},
		},
		{
			"failure/clustercache/SetupWithManager",
			"error happened in SetupWithManager of cluster cache",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := []string{
					os.Args[0],
				}
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetConfig().AnyTimes().Return(&rest.Config{})
				mgr.EXPECT().GetHTTPClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetCache().AnyTimes().Return(nil)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(scheme)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(config.Controller{SkipNameValidation: ptr.To(true)})
				mgr.EXPECT().Add(gomock.Any()).AnyTimes().DoAndReturn(newDoAndFuncMockError([]int{1}))
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.SetupSignalHandler = newDummySetupSignalHandler()
			},
		},
		{
			"failure/dcicluster/SetupWithManager",
			"error happened in SetupWithManager of dcicluster",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := []string{
					os.Args[0],
				}
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetConfig().AnyTimes().Return(&rest.Config{})
				mgr.EXPECT().GetHTTPClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetCache().AnyTimes().Return(nil)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(scheme)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(config.Controller{SkipNameValidation: ptr.To(true)})
				mgr.EXPECT().Add(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.SetupSignalHandler = newDummySetupSignalHandler()
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy([]int{1})
			},
		},
		{
			"failure/dcimachine/SetupWithManager",
			"error happened in SetupWithManager of dcimachine",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := []string{
					os.Args[0],
				}
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetConfig().AnyTimes().Return(&rest.Config{})
				mgr.EXPECT().GetHTTPClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetCache().AnyTimes().Return(nil)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(scheme)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(config.Controller{SkipNameValidation: ptr.To(true)})
				mgr.EXPECT().Add(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.SetupSignalHandler = newDummySetupSignalHandler()
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy([]int{2})
			},
		},
		{
			"failure/mgr.Add/metrics",
			"error happened in mgr.Add for metrics",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := []string{
					os.Args[0],
					"--metrics-cert-path=" + pemDir,
				}
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetConfig().AnyTimes().Return(&rest.Config{})
				mgr.EXPECT().GetHTTPClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetCache().AnyTimes().Return(nil)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(scheme)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(config.Controller{SkipNameValidation: ptr.To(true)})
				mgr.EXPECT().Add(gomock.Any()).AnyTimes().DoAndReturn(newDoAndFuncMockError([]int{2}))
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.SetupSignalHandler = newDummySetupSignalHandler()
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy(nil)
			},
		},
		{
			"failure/mgr.Add/webhook",
			"error happened in mgr.Add for webhook",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := []string{
					os.Args[0],
					"--webhook-cert-path=" + pemDir,
				}
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetConfig().AnyTimes().Return(&rest.Config{})
				mgr.EXPECT().GetHTTPClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetCache().AnyTimes().Return(nil)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(scheme)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(config.Controller{SkipNameValidation: ptr.To(true)})
				mgr.EXPECT().Add(gomock.Any()).AnyTimes().DoAndReturn(newDoAndFuncMockError([]int{2}))
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.SetupSignalHandler = newDummySetupSignalHandler()
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy(nil)
			},
		},
		{
			"failure/mgr.AddHealthzCheck",
			"error happened in mgr.AddHealthzCheck",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := []string{
					os.Args[0],
				}
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetConfig().AnyTimes().Return(&rest.Config{})
				mgr.EXPECT().GetHTTPClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetCache().AnyTimes().Return(nil)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(scheme)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(config.Controller{SkipNameValidation: ptr.To(true)})
				mgr.EXPECT().Add(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().AddHealthzCheck(gomock.Any(), gomock.Any()).AnyTimes().Return(errors.New("mocked error in mgr.AddHealthzCheck"))
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.SetupSignalHandler = newDummySetupSignalHandler()
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy(nil)
			},
		},
		{
			"failure/mgr.AddReadyzCheck",
			"error happened in mgr.AddReadyzCheck",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := []string{
					os.Args[0],
				}
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetConfig().AnyTimes().Return(&rest.Config{})
				mgr.EXPECT().GetHTTPClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetCache().AnyTimes().Return(nil)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(scheme)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(config.Controller{SkipNameValidation: ptr.To(true)})
				mgr.EXPECT().Add(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().AddHealthzCheck(gomock.Any(), gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().AddReadyzCheck(gomock.Any(), gomock.Any()).AnyTimes().Return(errors.New("mocked error in mgr.AddReadyzCheck"))
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.SetupSignalHandler = newDummySetupSignalHandler()
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy(nil)
			},
		},
		{
			"failure/mgr.Start",
			"error happened in mgr.Start",
			1,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := []string{
					os.Args[0],
				}
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetConfig().AnyTimes().Return(&rest.Config{})
				mgr.EXPECT().GetHTTPClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetCache().AnyTimes().Return(nil)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(scheme)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(config.Controller{SkipNameValidation: ptr.To(true)})
				mgr.EXPECT().Add(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().AddHealthzCheck(gomock.Any(), gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().AddReadyzCheck(gomock.Any(), gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().Start(gomock.Any()).AnyTimes().Return(errors.New("mocked error in mgr.Start"))
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.SetupSignalHandler = newDummySetupSignalHandler()
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy(nil)
			},
		},
		{
			"success",
			"succeed to run run()",
			0,
			func() {
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				args := []string{
					os.Args[0],
				}
				// create mock for manager
				mgr := mock.NewMockManager(c)
				mgr.EXPECT().GetConfig().AnyTimes().Return(&rest.Config{})
				mgr.EXPECT().GetHTTPClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetCache().AnyTimes().Return(nil)
				mgr.EXPECT().GetClient().AnyTimes().Return(nil)
				mgr.EXPECT().GetScheme().AnyTimes().Return(scheme)
				mgr.EXPECT().GetLogger().AnyTimes().Return(logger)
				mgr.EXPECT().GetControllerOptions().AnyTimes().Return(config.Controller{SkipNameValidation: ptr.To(true)})
				mgr.EXPECT().Add(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().GetEventRecorderFor(gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().AddHealthzCheck(gomock.Any(), gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().AddReadyzCheck(gomock.Any(), gomock.Any()).AnyTimes().Return(nil)
				mgr.EXPECT().Start(gomock.Any()).AnyTimes().Return(nil)
				// replace global variables
				os.Args = args
				ctrl.GetConfigOrDie = newDummyGetConfigOrDie()
				ctrl.NewManager = newDummyNewManager(mgr)
				ctrl.SetupSignalHandler = newDummySetupSignalHandler()
				ctrl.NewControllerManagedBy = newDummyNewControllerManagedBy(nil)
			},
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
			Controller: config.Controller{
				SkipNameValidation: ptr.To(true),
			},
		})
		return origNewControllerManagedBy(m).
			WithOptions(controller.Options{SkipNameValidation: ptr.To(true)})
	}
}

// newDummySetupSignalHandler returns a dummy function to replace ctrl.SetupSignalHandler
func newDummySetupSignalHandler() func() context.Context {
	return context.Background
}

// newDoAndFuncMockError returns a dummy function to mock error
func newDoAndFuncMockError(origCases []int) func(manager.Runnable) error {
	var callCounter int
	return func(manager.Runnable) error {
		callCounter++
		if slices.Contains(origCases, callCounter) {
			return errors.New("mocked error")
		}
		return nil
	}
}
