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

package testdb

import (
	"context"
)

func (d *TestDB) setupDBServerFailure() error {
	ctx := context.Background()

	if err := d.deployPhysicalDefault(ctx); err != nil {
		return err
	}

	if err := d.deployLocationDefault(ctx); err != nil {
		return err
	}

	if err := d.deployMaasDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCotsServerPoolFailure(ctx); err != nil {
		return err
	}

	if err := d.deployCotsServerGpuFailure(ctx); err != nil {
		return err
	}

	if err := d.deployCdiFailure(ctx); err != nil {
		return err
	}

	if err := d.deployCdiComputePoolFailure(ctx); err != nil {
		return err
	}

	if err := d.deployCdiBoxFailure(ctx); err != nil {
		return err
	}

	if err := d.deployCdiGpuFailure(ctx); err != nil {
		return err
	}

	if err := d.deployCdiNicFailure(ctx); err != nil {
		return err
	}

	if err := d.deployCdiSsdFailure(ctx); err != nil {
		return err
	}

	if err := d.deployTenantWithAddressRange(ctx); err != nil {
		return err
	}

	if err := d.deployNwSwitchFailure(ctx); err != nil {
		return err
	}

	if err := d.deployNwPortFailure(ctx); err != nil {
		return err
	}

	if err := d.deployOsInfoDefault(ctx); err != nil {
		return err
	}

	return nil
}
