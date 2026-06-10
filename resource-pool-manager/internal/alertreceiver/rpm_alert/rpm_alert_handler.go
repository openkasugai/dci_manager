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

package rpm_alert

import (
	"context"
	"fmt"

	"resource-pool-manager/pkg/alertreceiver"

	corev1 "k8s.io/api/core/v1"
	client "sigs.k8s.io/controller-runtime/pkg/client"
)

// AlertReceiverNewOptions is alias of alertreceiver.AlertReceiverNewOptions.
type AlertReceiverNewOptions = alertreceiver.AlertReceiverNewOptions

// RPMAlertReceiverNewOptions defines the options for creating RPMAlertReceiver.
type RPMAlertReceiverNewOptions struct {
	AlertReceiverNewOptions AlertReceiverNewOptions
	ResourcePoolNamespace   string
}

// rpmAlertReceiver is a struct that implements the AlertReceiver interface
// for handling RPMAlert related alerts.
type rpmAlertReceiver struct {
	alertReceiver alertreceiver.AlertReceiver
	httpMethod    *rpmAlertHTTPMethod
}

// Ensure rpmAlertReceiver implements the AlertReceiver interface
var _ alertreceiver.AlertReceiver = &rpmAlertReceiver{}

// NewAlertReceiver is a function to create a new AlertReceiver for Resource Pool Manager with the given options.
func NewAlertReceiver(
	options *RPMAlertReceiverNewOptions,
) (alertreceiver.AlertReceiver, error) {
	if options == nil || options.AlertReceiverNewOptions.Logger.GetSink() == nil {
		return nil, fmt.Errorf("expected options or Logger is not nil, but got nil")
	}
	logger := options.AlertReceiverNewOptions.Logger
	logger.Info("Setting up Resource Pool Manager Alert handler")

	// Create the HTTP method for the /alerts endpoint for Resource Pool Manager and set it into options
	httpMethod, err := newAlertHandler(options)
	if err != nil {
		return nil, fmt.Errorf("failed to create AlertsHTTPMethod for Resource Pool Manager: %w", err)
	}
	options.AlertReceiverNewOptions.AlertsHTTPMethod = httpMethod

	alertReceiver, err := alertreceiver.NewAlertReceiver(&options.AlertReceiverNewOptions)
	if err != nil {
		return nil, fmt.Errorf("failed to create AlertReceiver for RPMAlert: %w", err)
	}

	return &rpmAlertReceiver{
		alertReceiver: alertReceiver,
		httpMethod:    httpMethod,
	}, nil
}

func (r *rpmAlertReceiver) Serve(
	ctx context.Context,
) error {
	// Attempt to get namespace for resource pool manager resources
	ns := &corev1.Namespace{}
	nsKey := client.ObjectKey{
		Name: r.httpMethod.resourcePoolNamespace,
	}
	if err := r.httpMethod.client.Get(ctx, nsKey, ns); err != nil {
		return fmt.Errorf("failed to get namespace for resource pool manager resources: %w", err)
	}

	return r.alertReceiver.Serve(ctx)
}
