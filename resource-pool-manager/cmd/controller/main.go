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
	"crypto/tls"
	"database/sql"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
	_ "k8s.io/client-go/plugin/pkg/client/auth"
	"k8s.io/klog/v2"
	"k8s.io/klog/v2/textlogger"
	"sigs.k8s.io/yaml"

	rpmv1 "resource-pool-manager/api/v1"
	cl "resource-pool-manager/internal/client"
	"resource-pool-manager/internal/controller"
	"resource-pool-manager/internal/db/model"
	"resource-pool-manager/internal/db/query"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	capiv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/certwatcher"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	capdv1 "cluster-api-provider-dci/api/v1beta2"

	webhookrpmv1 "resource-pool-manager/internal/webhook/v1"
	// +kubebuilder:scaffold:imports
)

// managerConfig defines the configMap for resource-pool-manager configuration.
type managerConfig struct {
	DB              configDB         `yaml:"db"`
	Infrastructures []configPhyInfra `yaml:"infrastructures"`
	Default         configDefault    `yaml:"default"`
}

// Database connection settings
type configDB struct {
	Host      string               `yaml:"host"`
	Port      int32                `yaml:"port"`
	DBName    string               `yaml:"dbname"`
	Username  string               `yaml:"username"`
	SSLMode   string               `yaml:"sslmode"`   // e.g., "disable", "require"
	SecretRef types.NamespacedName `yaml:"secretRef"` // Reference to the secret containing the password
}

// configPhyInfra defines the structure of DCI physical infrastructure configuration.
type configPhyInfra struct {
	Name string         `yaml:"name"`
	Maas configEndpoint `yaml:"maas"`
	Nw   configEndpoint `yaml:"nw"`
	Cdi  configEndpoint `yaml:"cdi"`
}

type configEndpoint struct {
	Host string `yaml:"host"`
	Port int32  `yaml:"port"`
}

// Default values used when creating resources
type configDefault struct {
	Location string `yaml:"location"` // Default location of infrastructure
	OS       struct {
		Distribution string `yaml:"distribution"`
		Version      string `yaml:"version"`
	} `yaml:"os"`
	CdiGrpName string `yaml:"cdiGrpName"`
}

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

const (
	defaultTTLSecondsAfterCompleted = 3600
)

//nolint:gochecknoinits // automatically generated code
func init() {
	klog.InitFlags(nil)
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(rpmv1.AddToScheme(scheme))
	utilruntime.Must(capdv1.AddToScheme(scheme))
	utilruntime.Must(capiv1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

func main() {
	if code := run(); code != 0 {
		os.Exit(code)
	}
}

//nolint:gocyclo,funlen // automatically generated code
func run() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var webhookCertPath, webhookCertName, webhookCertKey string
	var enableLeaderElection bool
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var tlsOpts []func(*tls.Config)
	var configName string
	var configNamespace string
	var resourcesPoolNamespace string
	var ttlSecondsAfterCompleted int
	var enableGRPCTLS bool
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&webhookCertPath, "webhook-cert-path", "", "The directory that contains the webhook certificate.")
	flag.StringVar(&webhookCertName, "webhook-cert-name", "tls.crt", "The name of the webhook certificate file.")
	flag.StringVar(&webhookCertKey, "webhook-cert-key", "tls.key", "The name of the webhook key file.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers")
	flag.StringVar(&configName, "config-name", "resource-pool-manager-config", "The name of configmap for resource-pool-manager.")
	flag.StringVar(&configNamespace, "config-namespace", "default", "The namespace of configmap for resource-pool-manager.")
	flag.StringVar(&resourcesPoolNamespace, "resources-pool-namespace", "dcirpm",
		"The namespace where LogicalServer and TenantLogicalInfra resources are deployed.")
	flag.IntVar(&ttlSecondsAfterCompleted, "ttl-seconds-after-completed", defaultTTLSecondsAfterCompleted,
		"The TTL (time-to-live) in seconds for DeviceAlert and MachineAlert resources after completion.")
	flag.BoolVar(&enableGRPCTLS, "grpc-tls", true,
		"If set, mTLS will be enabled for gRPC communication between physical infrastructure and resource pool manager")
	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(textlogger.NewLogger(textlogger.NewConfig()))

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("disabling http/2")
		c.NextProtos = []string{"http/1.1"}
	}

	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	// Create watchers for metrics and webhooks certificates
	var metricsCertWatcher, webhookCertWatcher *certwatcher.CertWatcher

	// Initial webhook TLS options
	webhookTLSOpts := tlsOpts

	if webhookCertPath != "" {
		setupLog.Info("initializing webhook certificate watcher using provided certificates",
			"webhook-cert-path", webhookCertPath, "webhook-cert-name", webhookCertName, "webhook-cert-key", webhookCertKey)

		var err error
		webhookCertWatcher, err = certwatcher.New(
			filepath.Join(webhookCertPath, webhookCertName),
			filepath.Join(webhookCertPath, webhookCertKey),
		)
		if err != nil {
			setupLog.Error(err, "failed to initialize webhook certificate watcher")
			return 1
		}

		webhookTLSOpts = append(webhookTLSOpts, func(config *tls.Config) {
			config.GetCertificate = webhookCertWatcher.GetCertificate
		})
	}

	webhookServer := webhook.NewServer(webhook.Options{
		TLSOpts: webhookTLSOpts,
	})

	// Metrics endpoint is enabled in 'config/default/kustomization.yaml'. The Metrics options configure the server.
	// More info:
	// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.20.4/pkg/metrics/server
	// - https://book.kubebuilder.io/reference/metrics.html
	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if secureMetrics {
		// FilterProvider is used to protect the metrics endpoint with authn/authz.
		// These configurations ensure that only authorized users and service accounts
		// can access the metrics endpoint. The RBAC are configured in 'config/rbac/kustomization.yaml'. More info:
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.20.4/pkg/metrics/filters#WithAuthenticationAndAuthorization
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	// If the certificate is not specified, controller-runtime will automatically
	// generate self-signed certificates for the metrics server. While convenient for development and testing,
	// this setup is not recommended for production.
	//
	// TODO(user): If you enable certManager, uncomment the following lines:
	// - [METRICS-WITH-CERTS] at config/default/kustomization.yaml to generate and use certificates
	// managed by cert-manager for the metrics server.
	// - [PROMETHEUS-WITH-CERTS] at config/prometheus/kustomization.yaml for TLS certification.
	if metricsCertPath != "" {
		setupLog.Info("initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)

		var err error
		metricsCertWatcher, err = certwatcher.New(
			filepath.Join(metricsCertPath, metricsCertName),
			filepath.Join(metricsCertPath, metricsCertKey),
		)
		if err != nil {
			setupLog.Error(err, "to initialize metrics certificate watcher", "error", err)
			return 1
		}

		metricsServerOptions.TLSOpts = append(metricsServerOptions.TLSOpts, func(config *tls.Config) {
			config.GetCertificate = metricsCertWatcher.GetCertificate
		})
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme,
		Cache: cache.Options{
			ByObject: map[client.Object]cache.ByObject{
				&capdv1.DCIMachine{}: {
					Namespaces: map[string]cache.Config{
						cache.AllNamespaces: {},
					},
				},
				&capiv1.Machine{}: {
					Namespaces: map[string]cache.Config{
						cache.AllNamespaces: {},
					},
				},
			},
			DefaultNamespaces: map[string]cache.Config{
				resourcesPoolNamespace: {},
			},
		},
		Metrics:                metricsServerOptions,
		WebhookServer:          webhookServer,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "b7074230.example.com",
		// LeaderElectionReleaseOnCancel defines if the leader should step down voluntarily
		// when the Manager ends. This requires the binary to immediately end when the
		// Manager is stopped, otherwise, this setting is unsafe. Setting this significantly
		// speeds up voluntary leader transitions as the new leader don't have to wait
		// LeaseDuration time first.
		//
		// In the default scaffold provided, the program ends immediately after
		// the manager stops, so would be fine to enable this option. However,
		// if you are doing or is intended to do any operation such as perform cleanups
		// after the manager stops then its usage might be unsafe.
		// LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		return 1
	}

	// get configuration for connection
	config, err := getManagerConfig(ctx, mgr, configName, configNamespace)
	if err != nil {
		setupLog.Error(err, "unable to parse config")
		return 1
	}

	// setup database connection
	db, err := connectDatabase(ctx, mgr, &config.DB)
	if err != nil {
		setupLog.Error(err, "failed to set up database")
		return 1
	}
	defer func() {
		var sqlDB *sql.DB
		sqlDB, err = db.DB()
		if err != nil {
			setupLog.Error(err, "failed to get sql.DB")
		} else if sqlDB != nil {
			if err = sqlDB.Close(); err != nil {
				setupLog.Error(err, "failed to close database connection")
			} else {
				setupLog.Info("database connection closed successfully.")
			}
		}
	}()

	// connect to DCI Physical Infra services
	setupLog.Info("connecting to DCI Physical Infra services", "grpc-tls", enableGRPCTLS)
	piClients := make(map[int32]controller.PhysicalInfraClientsType)
	for _, configInfra := range config.Infrastructures {
		// connect to MAAS service
		maasClient := cl.NewMaasClient()
		if err = maasClient.Connect(configInfra.Maas.Host, int(configInfra.Maas.Port), enableGRPCTLS); err != nil {
			setupLog.Error(err, "failed to connect to MAAS", "config", configInfra)
			return 1
		}
		defer func() { //nolint:gocritic // ignore
			if err = maasClient.Close(); err != nil {
				setupLog.Error(err, "failed to close MAAS client")
			}
		}()

		// connect to Network service
		networkClient := cl.NewNetworkClient()
		if err = networkClient.Connect(configInfra.Nw.Host, int(configInfra.Nw.Port), enableGRPCTLS); err != nil {
			setupLog.Error(err, "failed to connect to network", "config", configInfra)
			return 1
		}
		defer func() { //nolint:gocritic // ignore
			if err = networkClient.Close(); err != nil {
				setupLog.Error(err, "failed to close Network client")
			}
		}()

		// connect to CDI service
		cdiClient := cl.NewCdiClient()
		if err = cdiClient.Connect(configInfra.Cdi.Host, int(configInfra.Cdi.Port), enableGRPCTLS); err != nil {
			setupLog.Error(err, "failed to connect to CDI", "config", configInfra)
			return 1
		}
		defer func() { //nolint:gocritic // ignore
			if err = cdiClient.Close(); err != nil {
				setupLog.Error(err, "failed to close CDI client")
			}
		}()

		// get physical infra record by physical infra name to obtain its ID
		var tPhy *model.TPhysical
		qPhy := query.Q.TPhysical
		tPhy, err = qPhy.WithContext(ctx).Where(qPhy.Name.Eq(configInfra.Name)).First()
		if err != nil {
			setupLog.Error(err, "failed to find physical infra by name", "config", configInfra)
			return 1
		}
		// store clients in the map
		piClients[tPhy.ID] = controller.PhysicalInfraClientsType{
			Maas:    maasClient,
			Network: networkClient,
			Cdi:     cdiClient,
		}
	}

	err = setupLogicalServerController(mgr, piClients, config, resourcesPoolNamespace)
	if err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "LogicalServer")
		return 1
	}
	err = setupTenantLogicalInfraController(mgr)
	if err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "TenantLogicalInfra")
		return 1
	}
	err = setupDeviceAlertController(mgr, resourcesPoolNamespace, ttlSecondsAfterCompleted)
	if err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "DeviceAlert")
		return 1
	}
	err = setupMachineAlertController(mgr, resourcesPoolNamespace, ttlSecondsAfterCompleted)
	if err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "MachineAlert")
		return 1
	}

	if os.Getenv("ENABLE_WEBHOOKS") != "false" {
		validator := &webhookrpmv1.LogicalServerCustomValidator{}
		if err = validator.SetupLogicalServerWebhookWithManager(mgr); err != nil {
			setupLog.Error(err, "unable to create webhook", "webhook", "LogicalServer")
			return 1
		}
	}
	// +kubebuilder:scaffold:builder

	if metricsCertWatcher != nil {
		setupLog.Info("adding metrics certificate watcher to manager")
		if err := mgr.Add(metricsCertWatcher); err != nil {
			setupLog.Error(err, "unable to add metrics certificate watcher to manager")
			return 1
		}
	}

	if webhookCertWatcher != nil {
		setupLog.Info("adding webhook certificate watcher to manager")
		if err := mgr.Add(webhookCertWatcher); err != nil {
			setupLog.Error(err, "unable to add webhook certificate watcher to manager")
			return 1
		}
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		return 1
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		return 1
	}

	setupLog.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		return 1
	}

	return 0
}

// getSecretPassword is a function to get secret and get password data from the secret.
func getSecretPassword(ctx context.Context, reader client.Reader, secretNamespacedName types.NamespacedName) (string, error) {
	// get secret
	secret := &corev1.Secret{}
	if err := reader.Get(ctx, secretNamespacedName, secret); err != nil {
		return "", fmt.Errorf("failed to get secret %s: %w", secretNamespacedName.String(), err)
	}

	// get password data from the secret
	passwordData, ok := secret.Data["password"]
	if !ok {
		return "", fmt.Errorf("secret %s does not contain key 'password'", secretNamespacedName.String())
	}

	return string(passwordData), nil
}

// getManagerConfig is a function to get configMap and parse config.yaml in the configMap.
func getManagerConfig(ctx context.Context, mgr manager.Manager, name, nameSpace string) (*managerConfig, error) {
	// get config map
	r := mgr.GetAPIReader()
	cm := &corev1.ConfigMap{}
	if err := r.Get(ctx, types.NamespacedName{Name: name, Namespace: nameSpace}, cm); err != nil {
		return nil, fmt.Errorf("unable to get config map: %w", err)
	}

	// get config.yaml from config map
	cfgYaml := cm.Data["config.yaml"]

	// parse config.yaml
	cfg := &managerConfig{}
	if err := yaml.Unmarshal([]byte(cfgYaml), &cfg); err != nil {
		return nil, fmt.Errorf("unable to parse config.yaml: %w", err)
	}

	return cfg, nil
}

// connectDatabase is a function to connect to the database from the config and password obtained from the secret.
func connectDatabase(ctx context.Context, mgr manager.Manager, dbConfig *configDB) (*gorm.DB, error) {
	// get password for connection from secret
	password, err := getSecretPassword(ctx, mgr.GetAPIReader(), dbConfig.SecretRef)
	if err != nil {
		return nil, fmt.Errorf("failed to get DB password: %w", err)
	}

	sslMode := "disable"
	if dbConfig.SSLMode != "" {
		sslMode = dbConfig.SSLMode
	}

	// connect to database from the config and password
	dsn := fmt.Sprintf("host=%s user=%s password=%s dbname=%s port=%d sslmode=%s",
		dbConfig.Host, dbConfig.Username, password, dbConfig.DBName, dbConfig.Port, sslMode)
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		// Set logger to Silent to avoid logging SQL statements
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to open database connection: %w", err)
	}
	query.SetDefault(db)

	return db, nil
}

// setupLogicalServerController sets up the LogicalServer controller by one line.
func setupLogicalServerController(mgr manager.Manager,
	physicalInfraClients map[int32]controller.PhysicalInfraClientsType,
	cfg *managerConfig, resourcesPoolNamespace string) error {
	return (&controller.LogicalServerReconciler{
		Client:               mgr.GetClient(),
		Scheme:               mgr.GetScheme(),
		APIReader:            mgr.GetAPIReader(),
		Recorder:             mgr.GetEventRecorderFor("logicalserver-controller"),
		PhysicalInfraClients: physicalInfraClients,
		DefaultLoc:           cfg.Default.Location,
		DefaultOSType: rpmv1.OSType{
			Distribution: cfg.Default.OS.Distribution,
			Version:      cfg.Default.OS.Version,
		},
		DefaultCdiGrpName:     cfg.Default.CdiGrpName,
		ResourcePoolNamespace: resourcesPoolNamespace,
	}).SetupWithManager(mgr)
}

// setupTenantLogicalInfraController sets up the TenantLogicalInfra controller by one line.
func setupTenantLogicalInfraController(mgr manager.Manager) error {
	return (&controller.TenantLogicalInfraReconciler{
		Client:   mgr.GetClient(),
		Scheme:   mgr.GetScheme(),
		Recorder: mgr.GetEventRecorderFor("tenantlogicalinfra-controller"),
	}).SetupWithManager(mgr)
}

// setupDeviceAlertController sets up the DeviceAlert controller by one line.
func setupDeviceAlertController(mgr manager.Manager,
	resourcesPoolNamespace string, ttlSecondsAfterCompleted int) error {
	return (&controller.DeviceAlertReconciler{
		Client:                   mgr.GetClient(),
		Scheme:                   mgr.GetScheme(),
		Recorder:                 mgr.GetEventRecorderFor("devicealert-controller"),
		TTLSecondsAfterCompleted: ttlSecondsAfterCompleted,
		ResourcePoolNamespace:    resourcesPoolNamespace,
	}).SetupWithManager(mgr)
}

// setupMachineAlertController sets up the MachineAlert controller by one line.
func setupMachineAlertController(mgr manager.Manager,
	resourcesPoolNamespace string, ttlSecondsAfterCompleted int) error {
	return (&controller.MachineAlertReconciler{
		Client:                   mgr.GetClient(),
		Scheme:                   mgr.GetScheme(),
		Recorder:                 mgr.GetEventRecorderFor("machinealert-controller"),
		TTLSecondsAfterCompleted: ttlSecondsAfterCompleted,
		ResourcePoolNamespace:    resourcesPoolNamespace,
	}).SetupWithManager(mgr)
}
