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
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/go-logr/logr"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	client "sigs.k8s.io/controller-runtime/pkg/client"

	rpmv1 "resource-pool-manager/api/v1"
	"resource-pool-manager/pkg/alertreceiver/common"
)

// Keys for annotations and labels in AlertManager webhook messages
const (
	alertManagerDeviceAlertName             = "GPU ECC Double-Bit Error Detected"
	alertManagerDeviceAlertLabelNodeNameKey = "HostName"
	alertManagerDeviceAlertLabelGPUModelKey = "modelName"
	alertManagerDeviceAlertLabelGPUUUIDKey  = "UUID"
	alertManagerDeviceAlertLabelMIGUUIDKey  = "dra_mig_device_uuid"
	alertManagerDeviceAlertLabelTenantKey   = "tenant"

	alertManagerMachineAlertName             = "Processor or Memory Critical"
	alertManagerMachineAlertLabelHostNameKey = "host"
	alertManagerMachineAlertLabelServerIDKey = "server_id"
)

// Annotation keys and values for MachineAlert and DeviceAlert resources created by alert receiver for debug
const (
	alertReceiverCreationAnnotationKey   = "webhook.alert.receiver/created-by"
	alertReceiverCreationAnnotationValue = "rpm-alert-receiver"
)

// rpmAlertHTTPMethod defines a handler for processing AlertManager webhook messages related to MachineAlert and DeviceAlert.
type rpmAlertHTTPMethod struct {
	client                client.Client
	logger                logr.Logger
	resourcePoolNamespace string
}

// Ensure rpmAlertHTTPMethod implements the HandlerHTTPMethod interface.
var _ common.HandlerHTTPMethod = &rpmAlertHTTPMethod{}

// newAlertHandler is a function to create Kubernetes client for workload cluster from in-cluster configuration.
func newAlertHandler(
	options *RPMAlertReceiverNewOptions,
) (*rpmAlertHTTPMethod, error) {
	if options == nil || options.AlertReceiverNewOptions.Logger.GetSink() == nil {
		return nil, errors.New("expected options or Logger in options is not nil, but got nil")
	}

	// Get Resource Pool namespace from options and validate it
	resourcePoolNamespace := options.ResourcePoolNamespace
	if resourcePoolNamespace == "" {
		return nil, errors.New("expected ResourcePoolNamespace in options to be not empty, but got empty")
	}

	// Use scheme with rpmv1 (for XxxAlerts and LogicalServer) and corev1 (for Namespace)
	scheme := runtime.NewScheme()
	if err := rpmv1.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("failed to add resource-pool-manager scheme: %w", err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("failed to add corev1 scheme: %w", err)
	}

	// Get in-cluster config
	kubeconfig, err := InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to get in-cluster config: %w", err)
	}

	// Create management cluster client
	clientInCluster, err := NewClient(kubeconfig, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("failed to create client for management cluster: %w", err)
	}

	return &rpmAlertHTTPMethod{
		client:                clientInCluster,
		logger:                options.AlertReceiverNewOptions.Logger,
		resourcePoolNamespace: resourcePoolNamespace,
	}, nil
}

// Get is a function to handle GET requests to the /alerts endpoint.
// Alert Manager expects an 200 OK response, otherwise send_resolved will never work
func (h *rpmAlertHTTPMethod) Get(
	w http.ResponseWriter, _ *http.Request,
) {
	enc := json.NewEncoder(w)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	if err := enc.Encode("OK"); err != nil {
		h.logger.Error(err, "failed to encode messages for GET response")
	}
}

// Post is a function to handle POST requests to the /alerts endpoint.
func (h *rpmAlertHTTPMethod) Post(
	w http.ResponseWriter, req *http.Request,
) {
	dec := json.NewDecoder(req.Body)
	defer req.Body.Close()

	message := &common.AlertManagerHookMessage{}
	if err := dec.Decode(message); err != nil {
		h.logger.Error(err, "failed to decode message")
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	// Process the received alert message for RPMAlert
	if err := h.createAlertResource(req.Context(), message); err != nil {
		h.logger.Error(err, "failed to create RPMAlert resource")
		http.Error(w, "error happened for creating RPMAlert resource", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
}

// createAlertResource is a function to create RPMAlert resources
// based on the received AlertManager webhook message for RPMAlert.
func (h *rpmAlertHTTPMethod) createAlertResource(
	ctx context.Context, message *common.AlertManagerHookMessage,
) error {
	// Parse the received alert message and extract information for MachineAlert resource.
	serverRefs, err := h.extractMachineAlertInformation(ctx, message)
	if err != nil {
		return fmt.Errorf("failed to extract machine alert information: %w", err)
	}
	if len(serverRefs) != 0 {
		// Create MachineAlert resources based on the extracted information if found.
		if err = h.createMachineAlertResources(ctx, serverRefs); err != nil {
			return fmt.Errorf("failed to create MachineAlert resources: %w", err)
		}
	}

	// Parse the received alert message and extract information for DeviceAlert resource.
	deviceInfo, err := h.extractDeviceAlertInformation(message)
	if err != nil {
		// This case is only for failsafe, but extractDeviceAlertInformation always returns nil as error.
		return fmt.Errorf("failed to extract device alert information: %w", err)
	}
	if len(deviceInfo) != 0 {
		// Create DeviceAlert resources based on the extracted information if found.
		if err := h.createDeviceAlertResources(ctx, deviceInfo); err != nil {
			return fmt.Errorf("failed to create DeviceAlert resources: %w", err)
		}
	}

	return nil
}

// createMachineAlertResources is a function to create MachineAlert resources.
//
//nolint:dupl // This function has similar code structure with createDeviceAlertResources, but the content is different
func (h *rpmAlertHTTPMethod) createMachineAlertResources(
	ctx context.Context, serverRefs []corev1.ObjectReference,
) error {
	h.logger.Info("Valid alerts found in the received message, start to create MachineAlert resources")
	var err error
	for _, serverRef := range serverRefs {
		ma := &rpmv1.MachineAlert{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "rpm-alert-receiver-",
				Namespace:    h.resourcePoolNamespace,
				Annotations: map[string]string{
					alertReceiverCreationAnnotationKey: alertReceiverCreationAnnotationValue,
				},
			},
			Spec: rpmv1.MachineAlertSpec{
				ServerRef: serverRef,
				Source:    rpmv1.MachineAlertSourceAlertReceiverOnManager,
				Reason:    alertManagerMachineAlertName,
			},
		}
		if createErr := h.client.Create(ctx, ma); createErr != nil {
			createErr = fmt.Errorf("failed to create MachineAlert for serverRef '%v': %w", serverRef, createErr)
			err = fmt.Errorf("%w: %w", createErr, err)
			// Continue to create other MachineAlert resources with appending errors, although an error occurs
			continue
		}
		h.logger.Info("Created MachineAlert resource", "namespace", ma.Namespace, "name", ma.Name)
	}
	return err
}

// createDeviceAlertResources is a function to create DeviceAlert resources.
//
//nolint:dupl // This function has similar code structure with createMachineAlertResources, but the content is different
func (h *rpmAlertHTTPMethod) createDeviceAlertResources(
	ctx context.Context, deviceInfo []rpmv1.DeviceInfo,
) error {
	h.logger.Info("Valid alerts found in the received message, start to create DeviceAlert resources")
	var err error
	for _, device := range deviceInfo {
		da := &rpmv1.DeviceAlert{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "rpm-alert-receiver-",
				Namespace:    h.resourcePoolNamespace,
				Annotations: map[string]string{
					alertReceiverCreationAnnotationKey: alertReceiverCreationAnnotationValue,
				},
			},
			Spec: rpmv1.DeviceAlertSpec{
				DeviceInfo: device,
				Source:     rpmv1.DeviceAlertSourceAlertReceiverOnManager,
				Reason:     alertManagerDeviceAlertName,
			},
		}
		if createErr := h.client.Create(ctx, da); createErr != nil {
			createErr = fmt.Errorf("failed to create DeviceAlert for device '%v': %w", device, createErr)
			err = fmt.Errorf("%w: %w", createErr, err)
			// Continue to create other DeviceAlert resources with appending errors, although an error occurs
			continue
		}
		h.logger.Info("Created DeviceAlert resource", "namespace", da.Namespace, "name", da.Name)
	}
	return err
}

// extractMachineAlertInformation is a function to parse the received Prometheus AlertManager webhook message
// and extract information to create MachineAlert from alerts in webhook message.
func (h *rpmAlertHTTPMethod) extractMachineAlertInformation(
	ctx context.Context, message *common.AlertManagerHookMessage,
) ([]corev1.ObjectReference, error) {
	// List LogicalServer resources in the Resource Pool namespace
	lsList := &rpmv1.LogicalServerList{}
	if err := h.client.List(ctx, lsList, client.InNamespace(h.resourcePoolNamespace)); err != nil {
		return nil, fmt.Errorf("failed to list LogicalServer resources in namespace %s: %w", h.resourcePoolNamespace, err)
	}

	// serverRefs is a slice of ObjectReference for LogicalServer resources which have the same serverID with alerts in the received message
	serverRefs := make([]corev1.ObjectReference, 0)
	for idx := range message.Alerts {
		alertName := message.Alerts[idx].Labels[common.AlertManagerAlertLabelAlertNameKey]
		alertStatus := message.Alerts[idx].Status

		if alertName != alertManagerMachineAlertName || alertStatus == common.AlertManagerAlertStatusResolved {
			// Skip non-MachineAlert alerts or resolved alerts
			continue
		}

		nodeName, isFoundNodeName := message.Alerts[idx].Labels[alertManagerMachineAlertLabelHostNameKey]
		serverID, isFoundServerID := message.Alerts[idx].Labels[alertManagerMachineAlertLabelServerIDKey]

		if !isFoundNodeName || !isFoundServerID {
			// We do not return an error since the same error is expected to occur even if retried,
			// and just skip this alert and continue processing.
			h.logger.Error(nil, "expected labels are missing in alert",
				"alertName", alertName,
				"labels", message.Alerts[idx].Labels,
				"nodeNameKey", alertManagerMachineAlertLabelHostNameKey,
				"serverIDKey", alertManagerMachineAlertLabelServerIDKey,
			)
			continue
		}

		// Find the LogicalServer resource with the same serverID
		var ls *rpmv1.LogicalServer
		for i := range lsList.Items {
			l := &lsList.Items[i]
			if l.Status.ServerID != nil && *l.Status.ServerID == serverID {
				ls = &lsList.Items[i]
				break
			}
		}
		if ls == nil {
			// If the LogicalServer resource with the same serverID is not found,
			// this alert will be ignored in creating MachineAlert resource, but continue to process other alerts
			h.logger.Info("LogicalServer resource with the same serverID is not found, maybe already deleted",
				"serverID", serverID, "nodeName", nodeName)
			continue
		}
		if slices.ContainsFunc(serverRefs, func(ref corev1.ObjectReference) bool {
			return ref.Name == ls.Name && ref.Namespace == ls.Namespace
		}) {
			continue
		}
		serverRefs = append(serverRefs, corev1.ObjectReference{
			APIVersion: rpmv1.GroupVersion.String(),
			Kind:       "LogicalServer",
			Name:       ls.Name,
			Namespace:  ls.Namespace,
			UID:        ls.UID,
		})
	}
	return serverRefs, nil
}

// extractDeviceAlertInformation is a function to parse the received Prometheus AlertManager webhook message
// and extract information to create DeviceAlert from alerts in webhook message.
//
//nolint:unparam // error always return nil, but keep for future and consistency with extractMachineAlertInformation
func (h *rpmAlertHTTPMethod) extractDeviceAlertInformation(
	message *common.AlertManagerHookMessage,
) ([]rpmv1.DeviceInfo, error) {
	// deviceInfo is a slice of DeviceInfo for the node
	deviceInfo := make([]rpmv1.DeviceInfo, 0)
	for idx := range message.Alerts {
		alertName := message.Alerts[idx].Labels[common.AlertManagerAlertLabelAlertNameKey]
		alertStatus := message.Alerts[idx].Status

		if alertName != alertManagerDeviceAlertName || alertStatus == common.AlertManagerAlertStatusResolved {
			// Skip non-DeviceAlert alerts or resolved alerts
			continue
		}

		model, isFoundModel := message.Alerts[idx].Labels[alertManagerDeviceAlertLabelGPUModelKey]
		gpuUUID, isFoundGPUUUID := message.Alerts[idx].Labels[alertManagerDeviceAlertLabelGPUUUIDKey]
		migUUID, isFoundMIGUUID := message.Alerts[idx].Labels[alertManagerDeviceAlertLabelMIGUUIDKey]

		if !isFoundModel || !isFoundGPUUUID {
			// We do not return an error since the same error is expected to occur even if retried,
			// and just skip this alert and continue processing.
			h.logger.Error(nil, "expected labels are missing in alert",
				"alertName", alertName,
				"labels", message.Alerts[idx].Labels,
				"modelKey", alertManagerDeviceAlertLabelGPUModelKey,
				"gpuUUIDKey", alertManagerDeviceAlertLabelGPUUUIDKey,
			)
			continue
		}

		var info *rpmv1.DeviceInfo
		for i := range deviceInfo {
			info = &deviceInfo[i]
			if info.Model == model && info.GPUUUID == gpuUUID {
				// If the same device info already exists and if MIG UUID is found,
				// add MIG UUID to the existing device info
				if isFoundMIGUUID && !slices.Contains(info.MIGUUIDs, migUUID) {
					info.MIGUUIDs = append(info.MIGUUIDs, migUUID)
				}
				break
			}
			info = nil
		}
		if info == nil {
			// If the same device info does not exist, create new device info and add to deviceInfo
			additionalInfo := rpmv1.DeviceInfo{
				Model:   model,
				GPUUUID: gpuUUID,
			}
			if isFoundMIGUUID {
				additionalInfo.MIGUUIDs = append(additionalInfo.MIGUUIDs, migUUID)
			}
			deviceInfo = append(deviceInfo, additionalInfo)
		}
	}
	return deviceInfo, nil
}
