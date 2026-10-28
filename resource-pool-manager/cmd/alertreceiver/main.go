package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"k8s.io/klog/v2"
	"k8s.io/klog/v2/textlogger"

	"resource-pool-manager/internal/alertreceiver/rpm_alert"
)

const (
	resourcePoolNamespaceEnvVarName = "RESOURCE_POOL_NAMESPACE"
	listenAddressEnvVarName         = "ALERT_RECEIVER_LISTEN_ADDRESS"
	listenPortEnvVarName            = "ALERT_RECEIVER_LISTEN_PORT"
)

// main is the main function for the alert receiver.
func main() {
	if code := run(); code != 0 {
		os.Exit(code)
	}
}

// run is a function to run the alert receiver.
func run() int {
	// Create logger
	klog.InitFlags(nil)
	logger := textlogger.NewLogger(textlogger.NewConfig()).WithName("rpm-alert-receiver")
	logger.Info("Starting alert receiver")

	// Setup alert receiver
	alertReceiver, err := rpm_alert.NewAlertReceiver(&rpm_alert.RPMAlertReceiverNewOptions{
		ResourcePoolNamespace: os.Getenv(resourcePoolNamespaceEnvVarName),
		AlertReceiverNewOptions: rpm_alert.AlertReceiverNewOptions{
			Logger:        logger,
			ListenAddress: os.Getenv(listenAddressEnvVarName),
			ListenPort:    os.Getenv(listenPortEnvVarName),
		},
	})
	if err != nil {
		logger.Error(err, "Failed to setup alert receiver")
		return 1
	}

	// Run alert receiver
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := alertReceiver.Serve(ctx); err != nil {
		logger.Error(err, "Stopped alert receiver")
	}

	return 0
}
